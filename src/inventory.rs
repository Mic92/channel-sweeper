//! S3 Inventory parquet reading.

use crate::plan::Row;
use anyhow::{anyhow, Context, Result};
use arrow_array::{Int64Array, StringArray, TimestampMillisecondArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ProjectionMask;
use std::fs::{self, File};
use std::path::Path;

/// Dev format: `key,size,mtime-epoch` lines.
pub fn read_csv(path: &Path) -> Result<impl Iterator<Item = Result<Row>>> {
    let text = fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    Ok(text
        .lines()
        .map(|l| {
            let mut it = l.splitn(3, ',');
            match (it.next(), it.next(), it.next()) {
                (Some(k), Some(s), Some(m)) => Ok(Row {
                    key: k.into(),
                    size: s.parse()?,
                    mtime: m.parse()?,
                }),
                _ => Err(anyhow!("bad inventory line {l:?}")),
            }
        })
        .collect::<Vec<_>>()
        .into_iter())
}

pub fn read_parquet(path: &Path) -> Result<impl Iterator<Item = Result<Row>>> {
    let file = File::open(path).with_context(|| format!("opening {}", path.display()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let schema = builder.parquet_schema();
    let indices: Vec<usize> = ["key", "size", "last_modified_date"]
        .iter()
        .map(|name| {
            (0..schema.num_columns())
                .find(|&i| schema.column(i).name() == *name)
                .ok_or_else(|| anyhow!("column {name} missing in {}", path.display()))
        })
        .collect::<Result<_>>()?;
    let mask = ProjectionMask::leaves(schema, indices);
    let reader = builder
        .with_projection(mask)
        .with_batch_size(65536)
        .build()?;

    Ok(reader.flat_map(|batch| match batch {
        Err(e) => vec![Err(e.into())],
        Ok(batch) => {
            let keys = batch.column(0).as_any().downcast_ref::<StringArray>();
            let sizes = batch.column(1).as_any().downcast_ref::<Int64Array>();
            let mtimes = batch
                .column(2)
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>();
            let (Some(keys), Some(sizes), Some(mtimes)) = (keys, sizes, mtimes) else {
                return vec![Err(anyhow!("unexpected inventory column types"))];
            };
            (0..batch.num_rows())
                .map(|i| {
                    Ok(Row {
                        key: keys.value(i).to_string(),
                        size: sizes.value(i).max(0) as u64,
                        mtime: mtimes.value(i) / 1000,
                    })
                })
                .collect()
        }
    }))
}
