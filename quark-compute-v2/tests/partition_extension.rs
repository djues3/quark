use arrow::array::StringArray;
use bytes::Bytes;
use quark_compute_v2::{
    Result,
    input::{FormatFramer, Framing, Partition, text::TextFormat},
};

#[test]
fn every_record_is_owned_once_for_every_partition_size() -> Result<()> {
    for data in [
        &b""[..],
        &b"\n\n"[..],
        &b"first\nsecond\nlast"[..],
        "α\r\nβ\nfinal".as_bytes(),
    ] {
        let expected = String::from_utf8_lossy(data)
            .split_inclusive('\n')
            .map(|line| {
                line.strip_suffix('\n')
                    .map(|s| s.strip_suffix('\r').unwrap_or(s))
                    .unwrap_or(line)
                    .to_owned()
            })
            .collect::<Vec<_>>();
        for size in 1..=data.len().max(1) {
            let mut actual = Vec::new();
            for start in (0..data.len()).step_by(size) {
                let end = (start + size).min(data.len());
                let prefix = usize::from(start > 0);
                let data_start = start - prefix;
                let mut extended_end = end;
                loop {
                    let partition = Partition::new(
                        Bytes::copy_from_slice(&data[data_start..extended_end]),
                        data_start as u64,
                        std::range::Range {
                            start: prefix,
                            end: end - data_start,
                        },
                        data.len() as u64,
                    );
                    match TextFormat::default().frame(&partition)? {
                        Framing::Complete(source) => {
                            for batch in source.open()? {
                                let batch = batch?;
                                actual.extend(
                                    batch
                                        .column(0)
                                        .as_any()
                                        .downcast_ref::<StringArray>()
                                        .unwrap()
                                        .iter()
                                        .map(|s| s.unwrap().to_owned()),
                                );
                            }
                            break;
                        }
                        Framing::NeedsMoreData(_) => {
                            assert!(extended_end < data.len());
                            extended_end += 1;
                        }
                    }
                }
            }
            assert_eq!(actual, expected, "partition size {size}, data {data:?}");
        }
    }
    Ok(())
}
