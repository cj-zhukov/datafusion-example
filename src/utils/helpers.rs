use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Float32Array, Float64Array, GenericByteArray,
    Int32Array, Int64Array, PrimitiveArray, StringArray, StructArray,
};
use datafusion::arrow::datatypes::{ArrowPrimitiveType, ByteArrayType, DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::{error::DataFusionError, prelude::*};
use rand::prelude::*;

use crate::{error::UtilsError, utils::dataframe::concat_arrays};

/// Get empty dataframe
///
/// # Examples
/// ```
/// # use color_eyre::Result;
/// use datafusion::prelude::*;
/// # use datafusion_example::{utils::helpers::get_empty_df};
/// # #[tokio::main]
/// # async fn main() -> Result<()> {
/// let ctx = SessionContext::new();
/// let df = get_empty_df(&ctx)?;
/// assert_eq!(df.schema().fields().len(), 0); // columns count
/// assert_eq!(df.count().await?, 0); // rows count
/// // note, this is different:
/// let df = ctx.read_empty()?;
/// assert_eq!(df.schema().fields().len(), 0); // columns count
/// assert_eq!(df.count().await?, 1); // rows count
/// # Ok(())
/// # }
/// ```
pub fn get_empty_df(ctx: &SessionContext) -> Result<DataFrame, UtilsError> {
    let batch = RecordBatch::new_empty(Arc::new(Schema::empty()));
    let df = ctx.read_batch(batch)?;
    Ok(df)
}

/// Get dataframe with random data
///
/// # Examples
/// ```
/// # use color_eyre::Result;
/// use datafusion::prelude::*;
/// use datafusion::arrow::datatypes::DataType;
/// # use datafusion_example::utils::helpers::get_random_df;
/// # #[tokio::main]
/// # async fn main() -> Result<()> {
/// let ctx = SessionContext::new();
/// let df = get_random_df(
///     &ctx,
///     &[DataType::Int32, DataType::Int32, DataType::Utf8],
///     5
/// )?;
/// // you will get something like this:
/// // +-------------+-------------+------------------------------------------------+
/// // | column_1    | column_2    | column_3                                       |
/// // +-------------+-------------+------------------------------------------------+
/// // | -2011004115 | 534224612   | UP                                             |
/// // | -442279868  | -2017845424 | SFyZO7kiz9aUFX71WzrbFLYpFlurRSs52jK0LsOFnGnf   |
/// // | 392026153   | -723595830  | E8WbxQcyzOmRXyOba7k3F                          |
/// // | -1268834036 | -1605973120 | 1ZXlu4amyJGU9nlopXWM0Q1vVbrxeFkVbJSwauztf3W28t |
/// // | -372071382  | 556199741   | 8KJXlmXf636CYtBQAL8JIXlOnlbXCoVV               |
/// // +-------------+-------------+------------------------------------------------+
/// # Ok(())
/// # }
/// ```
pub fn get_random_df(
    ctx: &SessionContext,
    types: &[DataType],
    rows: usize,
) -> Result<DataFrame, UtilsError> {
    let cols = types.len();
    if cols == 0 && rows == 0 {
        println!("returning empty dataframe");
        return get_empty_df(ctx);
    }

    let mut rng = rand::rng();
    let str_gen = |rng: &mut rand::rngs::ThreadRng| {
        let num = rng.random_range(1..50);
        (0..num)
            .map(|_| rng.sample(rand::distr::Alphanumeric) as char)
            .collect::<String>()
    };
    let int_gen = |rng: &mut rand::rngs::ThreadRng| rng.random::<i32>();
    let float_gen = |rng: &mut rand::rngs::ThreadRng| rng.random::<f32>();
    let bool_gen = |rng: &mut rand::rngs::ThreadRng| rng.random::<bool>();

    let mut columns: Vec<(String, Arc<dyn Array>)> = Vec::with_capacity(cols);
    for (i, col_type) in types.iter().enumerate() {
        let col_data = match col_type {
            DataType::Utf8 => {
                let data: Vec<String> = (1..=rows).map(|_| str_gen(&mut rng)).collect();
                let col: ArrayRef = Arc::new(StringArray::from(data));
                col
            }
            DataType::Int32 => {
                let data: Vec<i32> = (1..=rows).map(|_| int_gen(&mut rng)).collect();
                let col: ArrayRef = Arc::new(Int32Array::from(data));
                col
            }
            DataType::Float32 => {
                let data: Vec<f32> = (1..=rows).map(|_| float_gen(&mut rng)).collect();
                let col: ArrayRef = Arc::new(Float32Array::from(data));
                col
            }
            DataType::Boolean => {
                let data: Vec<bool> = (1..=rows).map(|_| bool_gen(&mut rng)).collect();
                let col: ArrayRef = Arc::new(BooleanArray::from(data));
                col
            }
            _ => unimplemented!(),
        };
        let col_name = format!("column_{}", i + 1);
        columns.push((col_name, col_data));
    }

    let res = DataFrame::from_columns(
        columns
            .iter()
            .map(|(name, col)| (name.as_str(), col.clone()))
            .collect::<Vec<_>>(),
    )?;
    Ok(res)
}

/// Add auto-increment column to dataframe
///
/// # Examples
/// ```
/// use datafusion::prelude::*;
/// # use color_eyre::Result;
/// # use datafusion_example::utils::helpers::add_pk_to_df;
/// # use datafusion_example::utils::datasets::ExampleDataset;
/// # use datafusion::assert_batches_eq;
/// # #[tokio::main]
/// # async fn main() -> Result<()> {
/// let ctx = SessionContext::new();
/// let cars = ExampleDataset::Cars;
/// let df = cars.dataframe(&ctx).await?.sort(vec![col("speed").sort(true, true)])?.limit(0, Some(5))?;
/// let res = add_pk_to_df(&ctx, df, "pk").await?;
/// assert_batches_eq!(
///  &[  
///    "+-------+-------+---------------------+----+",
///    "| car   | speed | time                | pk |",
///    "+-------+-------+---------------------+----+",
///    "| red   | 0.0   | 1996-04-12T12:05:15 | 0  |",
///    "| red   | 1.0   | 1996-04-12T12:05:14 | 1  |",
///    "| green | 2.0   | 1996-04-12T12:05:14 | 2  |",
///    "| red   | 3.0   | 1996-04-12T12:05:13 | 3  |",
///    "| red   | 7.0   | 1996-04-12T12:05:10 | 4  |",
///    "+-------+-------+---------------------+----+",
///  ],
///    &res.collect().await?
///  );
/// # Ok(())
/// # }
/// ```
pub async fn add_pk_to_df(
    ctx: &SessionContext,
    df: DataFrame,
    col_name: &str,
) -> Result<DataFrame, UtilsError> {
    let schema = df.schema().as_arrow().clone();
    let mut arrays = concat_arrays(df).await?;

    let first_array = arrays.first().ok_or_else(|| {
        DataFusionError::Execution("Cannot add PK to empty DataFrame".to_string())
    })?;
    let max_len = first_array.len();
    debug_assert!(max_len <= i32::MAX as usize);

    let pk_array: ArrayRef = Arc::new(Int32Array::from_iter(0..max_len as i32));
    arrays.push(pk_array);

    let mut new_fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    new_fields.push(Field::new(col_name, DataType::Int32, false));
    let new_schema = Arc::new(Schema::new(new_fields));

    let batch = RecordBatch::try_new(new_schema, arrays)?;
    let res = ctx.read_batch(batch)?;
    Ok(res)
}

/// Add int32 column to existing dataframe
///
/// # Examples
/// ```
/// use datafusion::prelude::*;
/// # use color_eyre::Result;
/// # use datafusion_example::utils::helpers::add_int_col_to_df;
/// # use datafusion_example::utils::datasets::ExampleDataset;
/// # use datafusion::assert_batches_eq;
/// # #[tokio::main]
/// # async fn main() -> Result<()> {
/// let ctx = SessionContext::new();
/// let cars = ExampleDataset::Cars;
/// let df = cars.dataframe(&ctx).await?.sort(vec![col("speed").sort(true, true)])?.limit(0, Some(5))?;
/// let data = vec![0, 1, 2, 3, 4];
/// let res = add_int_col_to_df(&ctx, df, data, "pk").await?;
/// assert_batches_eq!(
///  &[  
///    "+-------+-------+---------------------+----+",
///    "| car   | speed | time                | pk |",
///    "+-------+-------+---------------------+----+",
///    "| red   | 0.0   | 1996-04-12T12:05:15 | 0  |",
///    "| red   | 1.0   | 1996-04-12T12:05:14 | 1  |",
///    "| green | 2.0   | 1996-04-12T12:05:14 | 2  |",
///    "| red   | 3.0   | 1996-04-12T12:05:13 | 3  |",
///    "| red   | 7.0   | 1996-04-12T12:05:10 | 4  |",
///    "+-------+-------+---------------------+----+",
///  ],
///    &res.collect().await?
/// );
/// # Ok(())
/// # }
/// ```
pub async fn add_int_col_to_df(
    ctx: &SessionContext,
    df: DataFrame,
    data: Vec<i32>,
    col_name: &str,
) -> Result<DataFrame, UtilsError> {
    let schema = df.schema().as_arrow().clone();
    let mut arrays = concat_arrays(df).await?;
    let new_col: ArrayRef = Arc::new(Int32Array::from(data));
    arrays.push(new_col);
    let schema_new_col = Schema::new(vec![Field::new(col_name, DataType::Int32, true)]);
    let schema_new = Schema::try_merge(vec![schema, schema_new_col])?;
    let batch = RecordBatch::try_new(Arc::new(schema_new), arrays)?;
    let res = ctx.read_batch(batch)?;
    Ok(res)
}

/// Add string column to existing dataframe
///
/// # Examples
/// ```
/// use datafusion::prelude::*;
/// # use color_eyre::Result;
/// # use datafusion_example::utils::helpers::add_str_col_to_df;
/// # use datafusion_example::utils::datasets::ExampleDataset;
/// # use datafusion::assert_batches_eq;
/// # #[tokio::main]
/// # async fn main() -> Result<()> {
/// let ctx = SessionContext::new();
/// let cars = ExampleDataset::Cars;
/// let df = cars.dataframe(&ctx).await?.sort(vec![col("speed").sort(true, true)])?.limit(0, Some(3))?;
/// let data = vec!["foo", "bar", "baz"];
/// let res = add_str_col_to_df(&ctx, df, data, "name").await?;
/// assert_batches_eq!(
///  &[  
///     "+-------+-------+---------------------+------+",
///     "| car   | speed | time                | name |",
///     "+-------+-------+---------------------+------+",
///     "| red   | 0.0   | 1996-04-12T12:05:15 | foo  |",
///     "| red   | 1.0   | 1996-04-12T12:05:14 | bar  |",
///     "| green | 2.0   | 1996-04-12T12:05:14 | baz  |",
///     "+-------+-------+---------------------+------+",
///  ],
///    &res.collect().await?
/// );
/// # Ok(())
/// # }
/// ```
pub async fn add_str_col_to_df(
    ctx: &SessionContext,
    df: DataFrame,
    data: Vec<&str>,
    col_name: &str,
) -> Result<DataFrame, UtilsError> {
    let schema = df.schema().as_arrow().clone();
    let mut arrays = concat_arrays(df).await?;
    let new_col: ArrayRef = Arc::new(StringArray::from(data));
    arrays.push(new_col);
    let schema_new_col = Schema::new(vec![Field::new(col_name, DataType::Utf8, true)]);
    let schema_new = Schema::try_merge(vec![schema, schema_new_col])?;
    let batch = RecordBatch::try_new(Arc::new(schema_new), arrays)?;
    let res = ctx.read_batch(batch)?;
    Ok(res)
}

/// Add any numeric column to existing dataframe
///
/// # Examples
/// ```
/// use datafusion::prelude::*;
/// # use datafusion::arrow::array::PrimitiveArray;
/// # use datafusion::arrow::datatypes::Int32Type;
/// # use color_eyre::Result;
/// # use datafusion_example::utils::helpers::add_any_num_col_to_df;
/// # use datafusion_example::utils::datasets::ExampleDataset;
/// # use datafusion::assert_batches_eq;
/// # #[tokio::main]
/// # async fn main() -> Result<()> {
/// let ctx = SessionContext::new();
/// let cars = ExampleDataset::Cars;
/// let df = cars.dataframe(&ctx).await?.sort(vec![col("speed").sort(true, true)])?.limit(0, Some(5))?;
/// let data: PrimitiveArray<Int32Type> = vec![0, 1, 2, 3, 4].into();
/// let res = add_any_num_col_to_df(&ctx, df, data, "pk").await?;
/// assert_batches_eq!(
///  &[  
///    "+-------+-------+---------------------+----+",
///    "| car   | speed | time                | pk |",
///    "+-------+-------+---------------------+----+",
///    "| red   | 0.0   | 1996-04-12T12:05:15 | 0  |",
///    "| red   | 1.0   | 1996-04-12T12:05:14 | 1  |",
///    "| green | 2.0   | 1996-04-12T12:05:14 | 2  |",
///    "| red   | 3.0   | 1996-04-12T12:05:13 | 3  |",
///    "| red   | 7.0   | 1996-04-12T12:05:10 | 4  |",
///    "+-------+-------+---------------------+----+",
///  ],
///    &res.collect().await?
/// );
/// # Ok(())
/// # }
/// ```
pub async fn add_any_num_col_to_df<T>(
    ctx: &SessionContext,
    df: DataFrame,
    data: PrimitiveArray<T>,
    col_name: &str,
) -> Result<DataFrame, UtilsError>
where
    T: ArrowPrimitiveType,
{
    let schema = df.schema().as_arrow().clone();
    let mut arrays = concat_arrays(df).await?;
    let schema_new_col = Schema::new(vec![Field::new(col_name, data.data_type().clone(), true)]);
    let new_col: ArrayRef = Arc::new(data);
    arrays.push(new_col);
    let schema_new = Schema::try_merge(vec![schema, schema_new_col])?;
    let batch = RecordBatch::try_new(Arc::new(schema_new), arrays)?;
    let res = ctx.read_batch(batch)?;
    Ok(res)
}

/// Add any string column to existing dataframe
///
/// # Examples
/// ```
/// use datafusion::prelude::*;
/// # use datafusion::arrow::array::GenericByteArray;
/// # use datafusion::arrow::datatypes::Utf8Type;
/// # use color_eyre::Result;
/// # use datafusion_example::utils::helpers::add_any_str_col_to_df;
/// # use datafusion_example::utils::datasets::ExampleDataset;
/// # use datafusion::assert_batches_eq;
/// # #[tokio::main]
/// # async fn main() -> Result<()> {
/// let ctx = SessionContext::new();
/// let cars = ExampleDataset::Cars;
/// let df = cars.dataframe(&ctx).await?.sort(vec![col("speed").sort(true, true)])?.limit(0, Some(3))?;
/// let data: GenericByteArray<Utf8Type> = vec!["foo", "bar", "baz"].into();
/// let res = add_any_str_col_to_df(&ctx, df, data, "name").await?;
/// assert_batches_eq!(
///  &[  
///     "+-------+-------+---------------------+------+",
///     "| car   | speed | time                | name |",
///     "+-------+-------+---------------------+------+",
///     "| red   | 0.0   | 1996-04-12T12:05:15 | foo  |",
///     "| red   | 1.0   | 1996-04-12T12:05:14 | bar  |",
///     "| green | 2.0   | 1996-04-12T12:05:14 | baz  |",
///     "+-------+-------+---------------------+------+",
///  ],
///    &res.collect().await?
/// );
/// # Ok(())
/// # }
/// ```
pub async fn add_any_str_col_to_df<T>(
    ctx: &SessionContext,
    df: DataFrame,
    data: GenericByteArray<T>,
    col_name: &str,
) -> Result<DataFrame, UtilsError>
where
    T: ByteArrayType,
{
    let schema = df.schema().as_arrow().clone();
    let mut arrays = concat_arrays(df).await?;
    let schema_new_col = Schema::new(vec![Field::new(col_name, data.data_type().clone(), true)]);
    let new_col: ArrayRef = Arc::new(data);
    arrays.push(new_col);
    let schema_new = Schema::try_merge(vec![schema, schema_new_col])?;
    let batch = RecordBatch::try_new(Arc::new(schema_new), arrays)?;
    let res = ctx.read_batch(batch)?;
    Ok(res)
}

/// Add column to existing dataframe
///
/// # Examples
/// ```
/// # use color_eyre::Result;
/// use datafusion::prelude::*;
/// use datafusion::arrow::array::StringArray;
/// # use datafusion_example::utils::helpers::add_col_arr_to_df;
/// # use datafusion_example::utils::datasets::ExampleDataset;
/// # use datafusion::assert_batches_eq;
/// # #[tokio::main]
/// # async fn main() -> Result<()> {
/// let ctx = SessionContext::new();
/// let cars = ExampleDataset::Cars;
/// let df = cars.dataframe(&ctx).await?.sort(vec![col("speed").sort(true, true)])?.limit(0, Some(3))?;
/// let name = StringArray::from(vec!["foo", "bar", "baz"]);
/// let res = add_col_arr_to_df(&ctx, df, &name, "name").await?;
/// assert_batches_eq!(
///  &[  
///     "+-------+-------+---------------------+------+",
///     "| car   | speed | time                | name |",
///     "+-------+-------+---------------------+------+",
///     "| red   | 0.0   | 1996-04-12T12:05:15 | foo  |",
///     "| red   | 1.0   | 1996-04-12T12:05:14 | bar  |",
///     "| green | 2.0   | 1996-04-12T12:05:14 | baz  |",
///     "+-------+-------+---------------------+------+",
///  ],
///    &res.collect().await?
/// );
/// # Ok(())
/// # }
/// ```
pub async fn add_col_arr_to_df(
    ctx: &SessionContext,
    df: DataFrame,
    data: &dyn Array,
    col_name: &str,
) -> Result<DataFrame, UtilsError> {
    let schema = df.schema().as_arrow().clone();
    let mut arrays = concat_arrays(df).await?;
    let schema_new_col = Schema::new(vec![Field::new(col_name, data.data_type().clone(), true)]);

    let array: Arc<dyn Array> = match data.data_type() {
        DataType::Utf8 => {
            let array: &StringArray = data.as_any().downcast_ref().unwrap();
            Arc::new(array.to_owned())
        }
        DataType::Int32 => {
            let array: &Int32Array = data.as_any().downcast_ref().unwrap();
            Arc::new(array.to_owned())
        }
        DataType::Int64 => {
            let array: &Int64Array = data.as_any().downcast_ref().unwrap();
            Arc::new(array.to_owned())
        }
        DataType::Float32 => {
            let array: &Float32Array = data.as_any().downcast_ref().unwrap();
            Arc::new(array.to_owned())
        }
        DataType::Float64 => {
            let array: &Float64Array = data.as_any().downcast_ref().unwrap();
            Arc::new(array.to_owned())
        }
        DataType::Binary => {
            let array: &BinaryArray = data.as_any().downcast_ref().unwrap();
            Arc::new(array.to_owned())
        }
        DataType::Boolean => {
            let array: &BooleanArray = data.as_any().downcast_ref().unwrap();
            Arc::new(array.to_owned())
        }
        _ => unimplemented!(),
    };

    arrays.push(array);
    let schema_new = Schema::try_merge(vec![schema, schema_new_col])?;
    let batch = RecordBatch::try_new(Arc::new(schema_new), arrays)?;
    let res = ctx.read_batch(batch)?;
    Ok(res)
}

/// Select dataframe with all columns except to_exclude
/// (better use [`drop_columns`](https://docs.rs/datafusion/latest/datafusion/dataframe/struct.DataFrame.html#method.drop_columns))
///
/// # Examples
/// ```
/// use datafusion::prelude::*;
/// # use color_eyre::Result;
/// # use datafusion_example::utils::helpers::select_all_exclude;
/// # use datafusion_example::utils::datasets::ExampleDataset;
/// # use datafusion::assert_batches_eq;
/// # #[tokio::main]
/// # async fn main() -> Result<()> {
/// let ctx = SessionContext::new();
/// let cars = ExampleDataset::Cars;
/// let df = cars.dataframe(&ctx).await?.sort(vec![col("speed").sort(true, true)])?.limit(0, Some(3))?;
/// let res = select_all_exclude(df, &["speed", "time"])?;
/// assert_batches_eq!(
///  &[  
///    "+-------+",
///    "| car   |",
///    "+-------+",
///    "| red   |",
///    "| red   |",
///    "| green |",
///    "+-------+",
///  ],
///    &res.collect().await?
/// );
/// # Ok(())
/// # }
/// ```
pub fn select_all_exclude(df: DataFrame, to_exclude: &[&str]) -> Result<DataFrame, UtilsError> {
    let schema = df.schema().clone();
    let columns = schema
        .fields()
        .iter()
        .map(|x| x.name().as_str())
        .filter(|name| !to_exclude.contains(name))
        .collect::<Vec<_>>();
    let res = df.select_columns(&columns)?;
    Ok(res)
}

/// Extract values from a StructArray as Vec<Vec<String>>, row-wise
///
/// # Examples
/// ```
/// # use std::sync::Arc;
/// use datafusion::prelude::*;
/// # use datafusion::arrow::datatypes::{DataType, Field};
/// # use datafusion_example::utils::helpers::extract_struct_array_values;
/// # use color_eyre::Result;
/// # use datafusion::arrow::array::{ArrayRef, BooleanArray, Int32Array, StructArray};
/// # #[tokio::main]
/// # async fn main() -> Result<()> {
/// let boolean = Arc::new(BooleanArray::from(vec![true, true, false]));
/// let int = Arc::new(Int32Array::from(vec![42, 43, 44]));
/// let array = StructArray::from(vec![
///    (
///        Arc::new(Field::new("a", DataType::Boolean, false)),
///        boolean as ArrayRef,
///    ),
///    (
///        Arc::new(Field::new("b", DataType::Int32, false)),
///        int as ArrayRef,
///    ),
/// ]);
/// let res = extract_struct_array_values(&array);
/// assert_eq!(res, vec![vec!["true", "42"], vec!["true", "43"], vec!["false", "44"]]);
/// # Ok(())
/// # }
/// ```
pub fn extract_struct_array_values(array: &StructArray) -> Vec<Vec<String>> {
    let num_rows = array.len();
    let num_fields = array.num_columns();
    let mut result = Vec::with_capacity(num_rows);

    for row_idx in 0..num_rows {
        if array.is_null(row_idx) {
            result.push(vec![]);
            continue;
        }

        let mut row_values = Vec::with_capacity(num_fields);
        for col_idx in 0..num_fields {
            let col = array.column(col_idx);
            let value = if col.is_null(row_idx) {
                "null".to_string()
            } else if let Some(str_arr) = col.as_any().downcast_ref::<StringArray>() {
                str_arr.value(row_idx).to_string()
            } else if let Some(int_arr) = col.as_any().downcast_ref::<Int32Array>() {
                int_arr.value(row_idx).to_string()
            } else if let Some(bool_arr) = col.as_any().downcast_ref::<BooleanArray>() {
                bool_arr.value(row_idx).to_string()
            } else {
                unimplemented!()
            };
            row_values.push(value);
        }
        result.push(row_values);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::dataframe::{concat_df_batches, df_cols_to_struct, get_column_names};

    use color_eyre::Result;
    use datafusion::arrow::compute::concat_batches;
    use datafusion::arrow::datatypes::{Int32Type, Utf8Type};
    use rstest::rstest;

    #[rstest]
    #[case(dataframe!("id" => [1, 2, 3],"name" => ["foo", "bar", "baz"],"data" => [42, 43, 44])?, &["id"], Some(vec!["name", "data"]))]
    #[case(dataframe!("id" => [1, 2, 3],"name" => ["foo", "bar", "baz"],"data" => [42, 43, 44])?, &["name"], Some(vec!["id", "data"]))]
    #[case(dataframe!("id" => [1, 2, 3],"name" => ["foo", "bar", "baz"],"data" => [42, 43, 44])?, &["data"], Some(vec!["id", "name"]))]
    #[case(dataframe!("id" => [1, 2, 3],"name" => ["foo", "bar", "baz"],"data" => [42, 43, 44])?, &["id", "name"], Some(vec!["data"]))]
    #[case(dataframe!("id" => [1, 2, 3],"name" => ["foo", "bar", "baz"],"data" => [42, 43, 44])?, &["id", "data"], Some(vec!["name"]))]
    #[case(dataframe!("id" => [1, 2, 3],"name" => ["foo", "bar", "baz"],"data" => [42, 43, 44])?, &["name", "data"], Some(vec!["id"]))]
    #[case(dataframe!("id" => [1, 2, 3],"name" => ["foo", "bar", "baz"],"data" => [42, 43, 44])?, &["id", "name", "data"], None)]
    #[case(dataframe!("id" => [1, 2, 3],"name" => ["foo", "bar", "baz"],"data" => [42, 43, 44])?, &["foo"], Some(vec!["id", "name", "data"]))]
    #[case(dataframe!("id" => [1, 2, 3],"name" => ["foo", "bar", "baz"],"data" => [42, 43, 44])?, &[""], Some(vec!["id", "name", "data"]))]
    #[case(dataframe!()?, &["id", "name", "data"], None)]
    fn test_select_all_exclude(
        #[case] df: DataFrame,
        #[case] to_exclude: &[&str],
        #[case] expected: Option<Vec<&str>>,
    ) -> Result<()> {
        let df = select_all_exclude(df, to_exclude)?;
        let res = get_column_names(&df);
        assert_eq!(expected, res);
        Ok(())
    }

    #[tokio::test]
    #[rstest]
    #[case(dataframe!("id" => [1, 2, 3])?, vec![Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef, Arc::new(Int32Array::from(vec![0, 1, 2])) as ArrayRef])]
    #[case(dataframe!("name" => ["foo", "bar", "baz"])?, vec![Arc::new(StringArray::from(vec!["foo", "bar", "baz"])) as ArrayRef, Arc::new(Int32Array::from(vec![0, 1, 2])) as ArrayRef])]
    async fn test_add_pk_to_df(
        #[case] df: DataFrame,
        #[case] expected: Vec<ArrayRef>,
    ) -> Result<()> {
        let ctx = SessionContext::new();
        let df = add_pk_to_df(&ctx, df, "pk").await?;
        let schema = df.schema().as_arrow().clone();
        let batches = df.collect().await?;
        let batch = concat_batches(&Arc::new(schema), &batches)?;
        let arrays: Vec<ArrayRef> = batch.columns().to_vec();
        assert_eq!(arrays, expected);
        Ok(())
    }

    #[tokio::test]
    async fn test_add_pk_to_df_err() -> Result<()> {
        let ctx = SessionContext::new();
        let df = dataframe!()?;
        let result = add_pk_to_df(&ctx, df, "pk").await;
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        dbg!(err_msg.clone());
        assert!(err_msg.contains("DataFusionError"), "Empty DataFrame");
        Ok(())
    }

    #[tokio::test]
    #[rstest]
    #[case(dataframe!("id" => [1, 2, 3])?, vec![1, 2, 3], vec![Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef, Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef])]
    #[case(dataframe!("name" => ["foo", "bar", "baz"])?, vec![1, 2, 3], vec![Arc::new(StringArray::from(vec!["foo", "bar", "baz"])) as ArrayRef, Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef])]
    #[case(dataframe!("data" => [true, true, false])?, vec![1, 2, 3], vec![Arc::new(BooleanArray::from(vec![true, true, false])) as ArrayRef, Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef])]
    async fn test_add_int_col_to_df(
        #[case] df: DataFrame,
        #[case] data: Vec<i32>,
        #[case] expected: Vec<ArrayRef>,
    ) -> Result<()> {
        let ctx = SessionContext::new();
        let res = add_int_col_to_df(&ctx, df, data, "new_col").await?;
        let batch = concat_df_batches(res).await?;
        let arrays: Vec<ArrayRef> = batch.columns().to_vec();
        assert_eq!(arrays, expected);
        Ok(())
    }

    #[tokio::test]
    #[rstest]
    #[case(dataframe!("id" => [1, 2, 3])?, vec!["foo", "bar", "baz"], vec![Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef, Arc::new(StringArray::from(vec!["foo", "bar", "baz"])) as ArrayRef])]
    #[case(dataframe!("name" => ["foo", "bar", "baz"])?, vec!["foo", "bar", "baz"], vec![Arc::new(StringArray::from(vec!["foo", "bar", "baz"])) as ArrayRef, Arc::new(StringArray::from(vec!["foo", "bar", "baz"])) as ArrayRef])]
    #[case(dataframe!("data" => [true, true, false])?, vec!["foo", "bar", "baz"], vec![Arc::new(BooleanArray::from(vec![true, true, false])) as ArrayRef, Arc::new(StringArray::from(vec!["foo", "bar", "baz"])) as ArrayRef])]
    async fn test_add_str_col_to_df(
        #[case] df: DataFrame,
        #[case] data: Vec<&str>,
        #[case] expected: Vec<ArrayRef>,
    ) -> Result<()> {
        let ctx = SessionContext::new();
        let res = add_str_col_to_df(&ctx, df, data, "new_col").await?;
        let batch = concat_df_batches(res).await?;
        let arrays: Vec<ArrayRef> = batch.columns().to_vec();
        assert_eq!(arrays, expected);
        Ok(())
    }

    #[tokio::test]
    #[rstest]
    #[case(dataframe!("id" => [1, 2, 3])?, Into::<PrimitiveArray<Int32Type>>::into(vec![1, 2, 3]), vec![Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef, Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef])]
    #[case(dataframe!("name" => ["foo", "bar", "baz"])?, Into::<PrimitiveArray<Int32Type>>::into(vec![1, 2, 3]), vec![Arc::new(StringArray::from(vec!["foo", "bar", "baz"])) as ArrayRef, Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef])]
    #[case(dataframe!("data" => [true, true, false])?, Into::<PrimitiveArray<Int32Type>>::into(vec![1, 2, 3]), vec![Arc::new(BooleanArray::from(vec![true, true, false])) as ArrayRef, Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef])]
    async fn test_add_any_num_col_to_df<T: ArrowPrimitiveType>(
        #[case] df: DataFrame,
        #[case] data: PrimitiveArray<T>,
        #[case] expected: Vec<ArrayRef>,
    ) -> Result<()> {
        let ctx = SessionContext::new();
        let res = add_any_num_col_to_df(&ctx, df, data, "new_col").await?;
        let batch = concat_df_batches(res).await?;
        let arrays: Vec<ArrayRef> = batch.columns().to_vec();
        assert_eq!(arrays, expected);
        Ok(())
    }

    #[tokio::test]
    #[rstest]
    #[case(dataframe!("id" => [1, 2, 3])?, Into::<GenericByteArray<Utf8Type>>::into(vec!["foo", "bar", "baz"]), vec![Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef, Arc::new(StringArray::from(vec!["foo", "bar", "baz"])) as ArrayRef])]
    #[case(dataframe!("name" => ["foo", "bar", "baz"])?, Into::<GenericByteArray<Utf8Type>>::into(vec!["foo", "bar", "baz"]), vec![Arc::new(StringArray::from(vec!["foo", "bar", "baz"])) as ArrayRef, Arc::new(StringArray::from(vec!["foo", "bar", "baz"])) as ArrayRef])]
    #[case(dataframe!("data" => [true, true, false])?, Into::<GenericByteArray<Utf8Type>>::into(vec!["foo", "bar", "baz"]), vec![Arc::new(BooleanArray::from(vec![true, true, false])) as ArrayRef, Arc::new(StringArray::from(vec!["foo", "bar", "baz"])) as ArrayRef])]
    async fn test_add_any_str_col_to_df<T: ByteArrayType>(
        #[case] df: DataFrame,
        #[case] data: GenericByteArray<T>,
        #[case] expected: Vec<ArrayRef>,
    ) -> Result<()> {
        let ctx = SessionContext::new();
        let res = add_any_str_col_to_df(&ctx, df, data, "new_col").await?;
        let batch = concat_df_batches(res).await?;
        let arrays: Vec<ArrayRef> = batch.columns().to_vec();
        assert_eq!(arrays, expected);
        Ok(())
    }

    #[tokio::test]
    #[rstest]
    #[case(dataframe!("id" => [1, 2, 3])?, Arc::new(StringArray::from(vec!["foo", "bar", "baz"])), vec![Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef, Arc::new(StringArray::from(vec!["foo", "bar", "baz"])) as ArrayRef])]
    #[case(dataframe!("name" => ["foo", "bar", "baz"])?, Arc::new(Int32Array::from(vec![1, 2, 3])), vec![Arc::new(StringArray::from(vec!["foo", "bar", "baz"])) as ArrayRef, Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef])]
    #[case(dataframe!("data" => [true, true, false])?, Arc::new(BooleanArray::from(vec![true, true, false])), vec![Arc::new(BooleanArray::from(vec![true, true, false])) as ArrayRef, Arc::new(BooleanArray::from(vec![true, true, false])) as ArrayRef])]
    async fn test_add_col_arr_to_df(
        #[case] df: DataFrame,
        #[case] data: ArrayRef,
        #[case] expected: Vec<ArrayRef>,
    ) -> Result<()> {
        let ctx = SessionContext::new();
        let res = add_col_arr_to_df(&ctx, df, &data, "new_col").await?;
        let batch = concat_df_batches(res).await?;
        let arrays: Vec<ArrayRef> = batch.columns().to_vec();
        assert_eq!(arrays, expected);
        Ok(())
    }

    #[tokio::test]
    #[rstest]
    #[case(dataframe!("id" => [1, 2, 3],"name" => ["foo", "bar", "baz"],"data" => [42, 43, 44])?, &["id", "name", "data"], vec![vec!["1", "foo", "42"], vec!["2", "bar", "43"], vec!["3", "baz", "44"]])]
    #[case(dataframe!("id" => [1, 2, 3],"name" => ["foo", "bar", "baz"],"data" => [true, true, false])?, &["id", "name", "data"], vec![vec!["1", "foo", "true"], vec!["2", "bar", "true"], vec!["3", "baz", "false"]])]
    #[case(dataframe!("id" => [1, 2, 3],"name" => ["foo", "bar", "baz"])?, &["id", "name"], vec![vec!["1", "foo"], vec!["2", "bar"], vec!["3", "baz"]])]
    #[case(dataframe!("id" => [1, 2, 3])?, &["id"], vec![vec!["1"], vec!["2"], vec!["3"]])]
    async fn test_extract_struct_array_values(
        #[case] df: DataFrame,
        #[case] cols: &[&str],
        #[case] expected: Vec<Vec<&str>>,
    ) -> Result<()> {
        let ctx = SessionContext::new();
        let df = df_cols_to_struct(&ctx, df, cols, "new_col")
            .await?
            .select_columns(&["new_col"])?;
        let schema = df.schema().as_arrow().clone();
        let batches = df.collect().await?;
        let batch = concat_batches(&Arc::new(schema), &batches)?;
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let res = extract_struct_array_values(array);
        assert_eq!(res, expected);
        Ok(())
    }

    #[tokio::test]
    #[rstest]
    #[case(&[DataType::Int32], 1, vec![1, 1])]
    #[case(&[DataType::Int32, DataType::Int32], 2, vec![2, 2])]
    #[case(&[DataType::Int32, DataType::Int32, DataType::Int32], 3, vec![3, 3])]
    #[case(&[DataType::Int32, DataType::Int32, DataType::Int32], 4, vec![3, 4])]
    #[case(&[DataType::Int32, DataType::Int32, DataType::Int32], 5, vec![3, 5])]
    #[case(&[DataType::Int32, DataType::Int32, DataType::Int32], 10, vec![3, 10])]
    async fn test_get_random_df(
        #[case] types: &[DataType],
        #[case] rows: usize,
        #[case] expected: Vec<usize>,
    ) -> Result<()> {
        let ctx = SessionContext::new();
        let df = get_random_df(&ctx, types, rows)?;
        let batch = concat_df_batches(df).await?;
        let res = vec![batch.num_columns(), batch.num_rows()];
        assert_eq!(res, expected);
        Ok(())
    }
}
