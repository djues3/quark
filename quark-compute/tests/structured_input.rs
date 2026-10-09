use std::{num::NonZeroUsize, sync::Arc};

use arrow::{
    array::{BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray},
    compute::concat_batches,
    datatypes::{DataType, Field, Schema},
};
use bytes::Bytes;
use quark_compute::{
    Result,
    input::{FormatFramer, Framing, Partition, structured::StructuredFormat},
};
use quark_plan::CsvOptions;

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("message", DataType::Utf8, true),
        Field::new("value", DataType::Float64, true),
        Field::new("ok", DataType::Boolean, true),
    ]))
}

fn size() -> NonZeroUsize {
    NonZeroUsize::new(2).unwrap()
}

fn csv(data: &[u8], options: CsvOptions) -> Result<StructuredFormat> {
    let end = if options.has_header {
        StructuredFormat::csv_header_end(data, true).unwrap()
    } else {
        0
    };
    StructuredFormat::csv(schema(), &options, &data[..end], size())
}

fn decode(data: &[u8], format: &dyn FormatFramer, block_size: usize) -> Result<RecordBatch> {
    let mut batches = Vec::new();
    for start in (0..data.len()).step_by(block_size) {
        let end = (start + block_size).min(data.len());
        let data_start = start.saturating_sub(1);
        let mut read_end = end;
        loop {
            let partition = Partition::new(
                Bytes::copy_from_slice(&data[data_start..read_end]),
                data_start as u64,
                std::range::Range {
                    start: start - data_start,
                    end: end - data_start,
                },
                data.len() as u64,
            );
            match format.frame(&partition)? {
                Framing::Complete(source) => {
                    for batch in source.open()? {
                        let batch = batch?;
                        assert_eq!(batch.schema(), format.schema());
                        assert!(batch.num_rows() <= size().get());
                        batches.push(batch);
                    }
                    break;
                }
                Framing::NeedsMoreData(_) => {
                    assert!(read_end < data.len());
                    read_end += 1;
                }
            }
        }
    }
    Ok(concat_batches(&format.schema(), &batches)?)
}

#[test]
fn typed_records_are_owned_once_at_every_partition_size() -> Result<()> {
    let expected = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec![
                Some("hé,\"llo"),
                None,
                Some("last"),
            ])),
            Arc::new(Float64Array::from(vec![Some(1.5), None, Some(-2.0)])),
            Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
        ],
    )?;
    let json = "\n{\"id\":1,\"message\":\"hé,\\\"llo\",\"value\":1.5,\"ok\":true}\r\n{\"id\":2,\"message\":null}\n{\"id\":3,\"message\":\"last\",\"value\":-2,\"ok\":false}".as_bytes();
    let headed = "\r\nignored,ok,message,id,value\r\nx,true,\"hé,\"\"llo\",1,1.5\r\ny,,,2,\n\nz,false,last,3,-2".as_bytes();
    let headerless = "1;\"hé,\"\"llo\";1.5;true\r\n2;;;\n3;last;-2;false".as_bytes();
    let cases = [
        (json, StructuredFormat::json_lines(schema(), size())),
        (headed, csv(headed, CsvOptions::default())?),
        (
            headerless,
            csv(
                headerless,
                CsvOptions {
                    has_header: false,
                    delimiter: b';',
                    ..Default::default()
                },
            )?,
        ),
        (
            b"id,message,value,ok\r1,\"h\xc3\xa9,\"\"llo\",1.5,true\r2,,,\r3,last,-2,false",
            csv(
                b"id,message,value,ok\r1,\"h\xc3\xa9,\"\"llo\",1.5,true\r2,,,\r3,last,-2,false",
                CsvOptions::default(),
            )?,
        ),
    ];
    for (data, format) in cases {
        for block_size in 1..=data.len() {
            assert_eq!(
                decode(data, &format, block_size)?,
                expected,
                "block size {block_size}"
            );
        }
    }
    Ok(())
}

#[test]
fn empty_sources_headers_and_zero_column_projections() -> Result<()> {
    for data in [
        &b""[..],
        b"\n\r\n",
        b"id,message,value,ok",
        b"\nid,message,value,ok\r\n\n",
    ] {
        let format = csv(data, CsvOptions::default())?;
        assert_eq!(decode(data, &format, 1)?.num_rows(), 0);
    }
    for data in [&b""[..], b"\n \r\n"] {
        assert_eq!(
            decode(data, &StructuredFormat::json_lines(schema(), size()), 1)?.num_rows(),
            0
        );
    }
    let empty = Arc::new(Schema::empty());
    let data = b"ignored\na\nb\n";
    let format =
        StructuredFormat::csv(empty.clone(), &CsvOptions::default(), b"ignored\n", size())?;
    let batch = decode(data, &format, 1)?;
    assert_eq!((batch.num_columns(), batch.num_rows()), (0, 2));
    let format = StructuredFormat::json_lines(empty, size());
    let batch = decode(b"{}\n{}\n{}", &format, 1)?;
    assert_eq!((batch.num_columns(), batch.num_rows()), (0, 3));
    Ok(())
}

#[test]
fn csv_scan_projection_preserves_positions_headers_and_empty_batch_counts() -> Result<()> {
    let cases = [
        (
            &b"bad,message,2,true\nbad,other,4,false"[..],
            CsvOptions {
                has_header: false,
                ..Default::default()
            },
            &b""[..],
        ),
        (
            &b"ok,value,message,id\ntrue,2,message,bad\nfalse,4,other,bad"[..],
            CsvOptions::default(),
            &b"ok,value,message,id\n"[..],
        ),
    ];
    for (data, options, header) in cases {
        for columns in [vec![2], vec![]] {
            let format = StructuredFormat::csv_projected(
                schema(),
                columns.clone(),
                &options,
                header,
                size(),
            )?;
            for block_size in 1..=data.len() {
                let batch = decode(data, &format, block_size)?;
                assert_eq!(batch.num_rows(), 2);
                assert_eq!(batch.num_columns(), columns.len());
                if !columns.is_empty() {
                    assert_eq!(
                        batch.column(0).as_ref(),
                        &Float64Array::from(vec![2.0, 4.0])
                    );
                }
            }
        }
    }
    Ok(())
}

#[test]
fn csv_scan_projection_still_validates_width_quoting_and_selected_types() -> Result<()> {
    let options = CsvOptions {
        has_header: false,
        ..Default::default()
    };
    for columns in [vec![2], vec![]] {
        let format = StructuredFormat::csv_projected(schema(), columns, &options, &[], size())?;
        for data in [&b"1,message,2\n"[..], b"1,mes\"sage,2,true\n"] {
            assert!(decode(data, &format, data.len()).is_err());
        }
    }
    let format = StructuredFormat::csv_projected(schema(), vec![2], &options, &[], size())?;
    let data = b"bad,message,not-a-float,true\n";
    assert!(decode(data, &format, data.len()).is_err());
    Ok(())
}

#[test]
fn malformed_jsonl_fails_and_errors_terminate_the_iterator() -> Result<()> {
    for data in [
        &b"[]\n"[..],
        b"null\n",
        b"{\"id\":1} {\"id\":2}\n",
        b"{\n\"id\":1}\n",
        b"{\"id\":\"bad\"}\n",
        b"{\"id\":null}\n",
        b"{}\n",
        b"{\"id\":1,\"message\":\"\xff\"}\n",
        b"{\"id\":1,\"ok\":\"bad\"}\n",
        b"{\"id\":1.5}\n",
        b"{\"id\":9223372036854775808}\n",
    ] {
        let format = StructuredFormat::json_lines(schema(), size());
        assert!(decode(data, &format, data.len()).is_err(), "{data:?}");
        let partition = Partition::new(
            Bytes::copy_from_slice(data),
            0,
            std::range::Range {
                start: 0,
                end: data.len(),
            },
            data.len() as u64,
        );
        let Framing::Complete(source) = format.frame(&partition)? else {
            panic!("complete file")
        };
        let mut batches = source.open()?;
        assert!(batches.next().unwrap().is_err());
        assert!(batches.next().is_none());
    }
    Ok(())
}

#[test]
fn csv_rejects_invalid_headers_width_types_nulls_and_quoting() -> Result<()> {
    for header in [
        b"id,id,value,ok\n".as_slice(),
        b"message,value,ok\n",
        b"\"id\n",
    ] {
        assert!(csv(header, CsvOptions::default()).is_err());
    }
    for row in [
        "1,a,2,true,extra\n",
        "1,a,2\n",
        "bad,a,2,true\n",
        ",a,2,true\n",
        "1,\"unterminated,2,true",
        "1,\"embedded\nnewline\",2,true\n",
        "1,\"embedded\rnewline\",2,true\n",
        "1,\"a\"junk,2,true\n",
        "1,a\"b,2,true\n",
        "1,a,bad,true\n",
        "1,a,2,bad\n",
    ] {
        let data = format!("id,message,value,ok\n{row}");
        let format = csv(data.as_bytes(), CsvOptions::default())?;
        for block_size in [1, data.len()] {
            assert!(
                decode(data.as_bytes(), &format, block_size).is_err(),
                "{row:?}, size {block_size}"
            );
        }
        let format = csv(
            row.as_bytes(),
            CsvOptions {
                has_header: false,
                ..Default::default()
            },
        )?;
        assert!(
            decode(row.as_bytes(), &format, 1).is_err(),
            "headerless {row:?}"
        );
    }
    // Width remains the full header width even when selecting only a subset.
    let format = StructuredFormat::csv(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        &CsvOptions::default(),
        b"id,ignored\n",
        size(),
    )?;
    assert!(decode(b"id,ignored\n1\n", &format, 1).is_err());
    assert!(decode(b"id,ignored\n1,a,extra\n", &format, 1).is_err());
    Ok(())
}

#[test]
fn csv_header_acquisition_waits_for_a_complete_record() {
    let data = b"\n\r\n\"id\",message\r\n1,test\n";
    let expected = b"\n\r\n\"id\",message\r\n".len();
    for end in 0..expected {
        assert_eq!(StructuredFormat::csv_header_end(&data[..end], false), None);
    }
    assert_eq!(
        StructuredFormat::csv_header_end(data, false),
        Some(expected)
    );
    assert_eq!(
        StructuredFormat::csv_header_end(b"id,message", true),
        Some(10)
    );
}
