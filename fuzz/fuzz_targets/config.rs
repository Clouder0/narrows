#![no_main]
include!("common.rs");

libfuzzer_sys::fuzz_target!(|data: &[u8]| {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    let _ = config::relay::parse(text);
    let _ = config::outer::parse(text);
    let _ = config::inner::parse(text);
});
