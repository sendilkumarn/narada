#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    narada::fuzzing::translate_and_sse(data);
});
