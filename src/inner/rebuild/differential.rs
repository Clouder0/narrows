//! Rebuild edited uploads against an in-memory base without disk or HTTP.
use super::*;
use crate::{
    dedup::{MAX_LITERAL, Plan},
    upload::Upload,
};
use proptest::prelude::*;
use std::collections::HashMap;

fn document(values: &[u8]) -> Bytes {
    let fields = values
        .iter()
        .map(|v| format!("{}-{v}", "x".repeat(64 + *v as usize)))
        .collect::<Vec<_>>();
    Bytes::from(serde_json::to_vec(&("p".repeat(18000), fields)).unwrap())
}

fn apply(buf: &[u8], base: &Bytes) -> io::Result<Vec<u8>> {
    let mut frames = Frames::default();
    frames.push(buf);
    let Frame(OPEN, _, data) = frames.next()?.unwrap() else {
        panic!()
    };
    let open = Open::decode(&data)?;
    let mut gate = Gate::new(&open);
    let mut output = vec![];
    let mut copies = 0;
    while let Some(Frame(tag, _, data)) = frames.next()? {
        match tag {
            BODY => {
                let data = crate::upload::expand(
                    data,
                    &output[output.len().saturating_sub(LIT_PREFIX)..],
                )?;
                copies += usize::from(data[0] == 1);
                let mut bytes = match Op::decode(&data)? {
                    Op::Copy(at, len) => {
                        ensure(
                            at as usize + len as usize <= base.len(),
                            "COPY outside reference base",
                        )?;
                        base.slice(at as usize..(at + len) as usize)
                    }
                    Op::Lit(..) => data.slice(1..),
                };
                while !bytes.is_empty() {
                    let next = bytes.split_to(bytes.len().min(MAX_LITERAL));
                    output.extend_from_slice(gate.accept(&next)?);
                    assert!(output.len() < open.size);
                }
            }
            END => {
                assert_eq!(copies > 0, matches!(open.base, Base::Named { .. }));
                output.push(gate.end(&output)?);
                return Ok(output);
            }
            _ => panic!(),
        }
    }
    Err(invalid("missing END"))
}

#[test]
fn long_image_forks_keep_their_own_tail_and_first_byte_changes_go_cold() {
    use crate::{hints::Hints, now, upload};
    let mut hints = Hints::default();
    let mut bodies = HashMap::new();
    // Cross the 1 MiB value cut. Each branch extends past another
    // checkpoint, so returning to A must not select the newer B.
    let mut noise = vec![0; (1 << 20) + 384 + 2 * 80000];
    blake3::Hasher::new().finalize_xof().fill(&mut noise);
    for b in &mut noise {
        *b =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"[(*b & 63) as usize];
    }
    let (image, branches) = noise.split_at((1 << 20) + 384);
    let make = |meta, branch: usize, extend: bool| {
        let tail = &branches[branch * 80000..(branch + 1) * 80000];
        let mut doc = format!(r#"{{"m":{meta},"image":"data:image/png;base64,"#).into_bytes();
        doc.extend_from_slice(image);
        doc.extend_from_slice(br#"","history":[""#);
        doc.extend_from_slice(tail);
        if extend {
            doc.extend_from_slice(br#"",""#);
            // A distinct value only compressible against COPY output.
            doc.extend_from_slice(&tail[70000..74096]);
        }
        doc.extend_from_slice(br#""]}"#);
        Bytes::from(doc)
    };
    for (tenant, meta, branch, extend, cold) in [
        (41, 0, 0, false, true),
        (41, 0, 1, false, false),
        (41, 0, 0, true, false),
        (41, 0, 1, true, false),
        (41, 1, 0, false, true), // changed first checkpoint
        (42, 0, 0, false, true), // no cross-tenant references
    ] {
        let doc = make(meta, branch, extend);

        let chunks = [
            doc.slice(..19),
            doc.slice(19..doc.len() - 8192),
            doc.slice(doc.len() - 8192..),
        ];
        let (hash, points, parts) = upload::scan(&chunks).unwrap();
        let candidate = hints.best(tenant, &points, now());
        assert_eq!(candidate.is_none(), cold);
        let mut plan = Plan::choose(hash, &parts, candidate.clone(), false);
        assert_eq!(plan.base == Base::Ask, !extend);
        if plan.base == Base::Ask {
            plan = Plan::choose(hash, &parts, candidate, true);
        }
        let open = Open {
            method: http::Method::POST,
            tenant,
            attempt: 0,
            session: None,
            target: "127.0.0.1:1".parse().unwrap(),
            path: "/".parse().unwrap(),
            size: doc.len(),
            hash,
            headers: Default::default(),
            points: points.clone(),
            base: plan.base,
        };
        let empty = Bytes::new();
        let base = match plan.base {
            Base::None => &empty,
            Base::Named { name, .. } => &bodies[&(tenant, name)],
            Base::Ask => unreachable!(),
        };
        if extend {
            assert!((4096..4200).contains(&plan.lit));
        }
        let upload = Upload::encode(1, &open, &chunks, plan).unwrap();
        let mut buf = Frame(OPEN, 1, open.encode().unwrap()).bytes().to_vec();
        for block in upload.body {
            buf.extend_from_slice(&block.bytes);
        }
        assert!(apply(&buf, base).unwrap() == doc);
        if cold {
            assert!(buf.len() > 750000);
        } else if extend {
            assert!(buf.len() < 512);
        } else {
            assert!(buf.len() < 81000);
        }
        hints.stored(tenant, hash, points, parts, open.base.replaced(), now);
        bodies.insert((tenant, hash), doc);
    }
}

proptest! {
    #[test]
    fn edited_documents_or_miss_never_different_bytes(
        old in prop::collection::vec(0u8..32,1..80),
        edits in prop::collection::vec((0usize..100,any::<u8>(),0..3),1..40),
        flip in 0usize..18000
    ){
        let mut values=old.clone();
        for (at,byte,kind) in edits{
            let at=at%(values.len()+1);
            match kind{
                0 if at<values.len()=>{values.remove(at);}
                1 if at<values.len()=>values[at]=byte,
                _=>values.insert(at,byte)
            }
        }
        let base=document(&old);
        let body=document(&values);
        let (hash,points,parts)=crate::upload::scan(std::slice::from_ref(&body)).unwrap();
        let old_parts=crate::fingerprint(&base).unwrap();
        let plan=Plan::choose(hash,&parts,Some((*blake3::hash(&base).as_bytes(),old_parts)),false);
        prop_assert!(plan.lit<body.len()-17000);
        let open=Open{method:http::Method::POST,tenant:1,attempt:0,session:None,target:"127.0.0.1:1".parse().unwrap(),path:"/".parse().unwrap(),headers:Default::default(),hash,size:body.len(),points,base:plan.base};
        let upload=Upload::encode(1,&open,&[body.slice(..13),body.slice(13..)],plan).unwrap();
        let mut buf=Frame(OPEN,1,open.encode().unwrap()).bytes().to_vec();
        for block in upload.body {buf.extend_from_slice(&block.bytes);}
        prop_assert_eq!(apply(&buf,&base).unwrap(),body.as_ref());
        let mut damaged=base.to_vec();
        damaged[flip+3]^=1;
        prop_assert!(apply(&buf,&damaged.into()).is_err());
        prop_assert!(apply(&buf,&base.slice(..1024)).is_err());
    }
}
