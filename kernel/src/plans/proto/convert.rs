//! Conversions between kernel types and the prost-generated proto wire types.

use std::collections::HashMap;

use super::expressions::scalar::Value;
use super::plan::join_key_type::Kind as JoinKeyTypeKind;
use super::plan::{JoinKeyPrimitiveType as JoinKeyPrimitive, agg as proto_agg};
#[cfg(feature = "geo-type-in-dev")]
use super::schema::EdgeInterpolationAlgorithm as EdgeAlgo;
use super::schema::SimplePrimitiveType as Simple;
use super::schema::data_type::Kind as DataTypeKind;
use super::schema::metadata_value::Value as MetadataValueKind;
use super::schema::primitive_type::Kind as PrimitiveTypeKind;
use super::{
    expressions as proto_expr, operation as proto_op, plan as proto_plan, schema as proto_schema,
};
use crate::expressions::{
    ArrayData, BinaryExpression, BinaryExpressionOp, BinaryPredicate, BinaryPredicateOp,
    ColumnName, DecimalData, Expression, ExpressionFieldPatch, ExpressionStructPatch,
    JunctionPredicate, JunctionPredicateOp, MUMBLING_BITMAP_CONTAINS_NAME, MapData,
    MapToStructExpression, MapToStructOptions, OpaqueExpression, OpaquePredicate,
    ParseJsonExpression, Predicate, Scalar, StructData, UnaryExpression, UnaryExpressionOp,
    UnaryPredicate, UnaryPredicateOp, VariadicExpression, VariadicExpressionOp,
};
use crate::plans::ir::nodes::{
    Agg, Aggregate, DynamicScan, FileType, Filter, JoinKey, JoinKeyField, JoinKeyType, Operator,
    ParquetDataPageFormat, PrefixSum, Project, RelationRef, ScanFile, ScanJson, ScanParquet,
    SemiJoin, Values, WriteJson, WriteParquet, WriteParquetFiles,
};
use crate::plans::ir::plan::{Plan, PlanNode};
use crate::plans::{IoOperation, Operation};
use crate::schema::{
    ArrayType, DataType, DecimalType, IntervalDayToSecondType, IntervalYearToMonthType, MapType,
    MetadataValue, PrimitiveType, StructField, StructType,
};
#[cfg(feature = "geo-type-in-dev")]
use crate::schema::{EdgeInterpolationAlgorithm, GeographyType, GeometryType};
use crate::table_properties::ParquetCompressionCodec;
use crate::{FileMeta, FileSlice, KernelError, KernelResult};

// === Helpers ===

/// Converts each element of `items` into proto via [`From`].
fn convert_vec<'a, T, U>(items: &'a [T]) -> Vec<U>
where
    U: From<&'a T>,
{
    items.iter().map(U::from).collect()
}

/// Converts a slice of [`Expression`] references into proto.
fn convert_expr_vec<E>(items: &[E]) -> Vec<proto_expr::Expression>
where
    E: AsRef<Expression>,
{
    items.iter().map(|e| e.as_ref().into()).collect()
}

// === Operation / IoOperation to Proto ===

impl From<&Operation> for proto_op::Operation {
    fn from(op: &Operation) -> Self {
        let op = match op {
            Operation::IoOperation(io) => proto_op::operation::Op::Io(io.into()),
            Operation::QueryPlan(plan) => proto_op::operation::Op::QueryPlan(plan.into()),
        };
        proto_op::Operation { op: Some(op) }
    }
}

impl From<&IoOperation> for proto_op::IoOperation {
    fn from(io: &IoOperation) -> Self {
        use proto_op::io_operation::Op;
        let op = match io {
            IoOperation::FileListing { url, end } => Op::FileListing(proto_op::FileListing {
                url: url.to_string(),
                end: end.as_ref().map(ToString::to_string),
            }),
            IoOperation::ReadBytes { files } => Op::ReadBytes(proto_op::ReadBytes {
                files: convert_vec(files),
            }),
            IoOperation::WriteBytes {
                url,
                data,
                overwrite,
            } => Op::WriteBytes(proto_op::WriteBytes {
                url: url.to_string(),
                data: data.to_vec(),
                overwrite: *overwrite,
            }),
            IoOperation::HeadFile { url } => Op::HeadFile(proto_op::HeadFile {
                url: url.to_string(),
            }),
            IoOperation::AtomicCopy {
                source,
                destination,
            } => Op::AtomicCopy(proto_op::AtomicCopy {
                source: source.to_string(),
                destination: destination.to_string(),
            }),
            IoOperation::ParquetFooter { file } => Op::ParquetFooter(proto_op::ParquetFooter {
                file: Some(file.into()),
            }),
        };
        proto_op::IoOperation { op: Some(op) }
    }
}

impl From<&FileSlice> for proto_op::FileSlice {
    fn from(slice: &FileSlice) -> Self {
        let (url, range) = slice;
        proto_op::FileSlice {
            url: url.to_string(),
            range_start: range.as_ref().map(|r| r.start),
            range_end: range.as_ref().map(|r| r.end),
        }
    }
}

impl From<&FileMeta> for proto_plan::FileMeta {
    fn from(meta: &FileMeta) -> Self {
        proto_plan::FileMeta {
            location: meta.location.to_string(),
            size: meta.size,
            last_modified: meta.last_modified,
        }
    }
}

// === Plan / nodes to Proto ===

impl From<&Plan> for proto_plan::Plan {
    fn from(plan: &Plan) -> Self {
        // The plan's output schema is lost when converting to proto. It can be
        // reconstructed by traversing the nodes.
        proto_plan::Plan {
            nodes: convert_vec(&plan.nodes),
        }
    }
}

impl From<&PlanNode> for proto_plan::PlanNode {
    fn from(node: &PlanNode) -> Self {
        proto_plan::PlanNode {
            op: Some((&node.op).into()),
            inputs: node.inputs.iter().map(|&i| i as u32).collect(),
        }
    }
}

impl From<&Operator> for proto_plan::Operator {
    fn from(op: &Operator) -> Self {
        use proto_plan::operator::Op;
        let op = match op {
            Operator::ScanParquet(n) => Op::ScanParquet(n.into()),
            Operator::ScanJson(n) => Op::ScanJson(n.into()),
            Operator::Values(n) => Op::Values(n.into()),
            Operator::RelationSource(n) => Op::RelationSource(n.into()),
            Operator::Project(n) => Op::Project(n.into()),
            Operator::Filter(n) => Op::Filter(n.into()),
            Operator::DynamicScan(n) => Op::DynamicScan(n.into()),
            Operator::Aggregate(n) => Op::Aggregate(n.into()),
            Operator::PrefixSum(n) => Op::PrefixSum(n.into()),
            Operator::WriteJson(n) => Op::WriteJson(n.into()),
            Operator::WriteParquet(n) => Op::WriteParquet(n.into()),
            Operator::WriteParquetFiles(n) => Op::WriteParquetFiles(n.into()),
            Operator::SemiJoin(n) => Op::SemiJoin(n.into()),
            Operator::UnionAll(_) => Op::UnionAll(proto_plan::UnionAllNode {}),
        };
        proto_plan::Operator { op: Some(op) }
    }
}

impl From<&ScanFile> for proto_plan::ScanFile {
    fn from(file: &ScanFile) -> Self {
        proto_plan::ScanFile {
            meta: Some((&file.meta).into()),
            file_constants: convert_vec(&file.file_constants),
        }
    }
}

impl From<&ScanParquet> for proto_plan::ScanParquetNode {
    fn from(node: &ScanParquet) -> Self {
        proto_plan::ScanParquetNode {
            files: convert_vec(&node.files),
            file_constant_columns: node.file_constant_columns.clone(),
            schema: Some(node.schema.as_ref().into()),
        }
    }
}

impl From<&ScanJson> for proto_plan::ScanJsonNode {
    fn from(node: &ScanJson) -> Self {
        proto_plan::ScanJsonNode {
            files: convert_vec(&node.files),
            file_constant_columns: node.file_constant_columns.clone(),
            schema: Some(node.schema.as_ref().into()),
        }
    }
}

impl From<&Values> for proto_plan::ValuesNode {
    fn from(node: &Values) -> Self {
        let rows = node
            .rows
            .iter()
            .map(|row| proto_plan::ValuesRow {
                values: convert_vec(row),
            })
            .collect();
        proto_plan::ValuesNode {
            schema: Some(node.schema.as_ref().into()),
            rows,
        }
    }
}

impl From<&RelationRef> for proto_plan::RelationSourceNode {
    fn from(relation_ref: &RelationRef) -> Self {
        proto_plan::RelationSourceNode {
            id: relation_ref.id().to_owned(),
            schema: Some(relation_ref.schema().as_ref().into()),
        }
    }
}

impl From<&Project> for proto_plan::ProjectNode {
    fn from(node: &Project) -> Self {
        proto_plan::ProjectNode {
            expr: Some(node.expr.as_ref().into()),
            schema: Some(node.schema.as_ref().into()),
        }
    }
}

impl From<&WriteJson> for proto_plan::WriteJsonNode {
    fn from(node: &WriteJson) -> Self {
        Self {
            file_path: node.file_path.to_string(),
            overwrite: node.overwrite,
            ordered: node.ordered,
            schema: Some(node.schema.as_ref().into()),
        }
    }
}

impl From<&WriteParquet> for proto_plan::WriteParquetNode {
    fn from(node: &WriteParquet) -> Self {
        Self {
            output_schema: Some(node.output_schema.as_ref().into()),
            file_path: node.file_path.to_string(),
            overwrite: node.overwrite,
            ordered: node.ordered,
            compression_codec: node
                .compression_codec
                .map(|codec| proto_plan::ParquetCompressionCodec::from(codec) as i32),
            data_page_format: node
                .data_page_format
                .map(|format| proto_plan::ParquetDataPageFormat::from(format) as i32),
            write_schema: Some(node.write_schema.as_ref().into()),
            stats_agg: node
                .stats_agg
                .iter()
                .map(|stats| proto_plan::write_parquet_node::StatsAgg {
                    name: stats.name.clone(),
                    agg: Some((&stats.agg).into()),
                })
                .collect(),
        }
    }
}

impl From<&WriteParquetFiles> for proto_plan::WriteParquetFilesNode {
    fn from(node: &WriteParquetFiles) -> Self {
        Self {
            write_schema: Some(node.write_schema.as_ref().into()),
            base_url: node.base_url.to_string(),
            file_namer: node.file_namer.to_bytes(),
            emit_empty_file: node.emit_empty_file,
            compression_codec: node
                .compression_codec
                .map(|codec| proto_plan::ParquetCompressionCodec::from(codec) as i32),
            data_page_format: node
                .data_page_format
                .map(|format| proto_plan::ParquetDataPageFormat::from(format) as i32),
        }
    }
}

impl From<ParquetCompressionCodec> for proto_plan::ParquetCompressionCodec {
    fn from(codec: ParquetCompressionCodec) -> Self {
        match codec {
            ParquetCompressionCodec::Uncompressed => Self::Uncompressed,
            ParquetCompressionCodec::Snappy => Self::Snappy,
            ParquetCompressionCodec::Gzip => Self::Gzip,
            ParquetCompressionCodec::Lz4 => Self::Lz4,
            ParquetCompressionCodec::Lz4Raw => Self::Lz4Raw,
            ParquetCompressionCodec::Zstd => Self::Zstd,
        }
    }
}

impl From<ParquetDataPageFormat> for proto_plan::ParquetDataPageFormat {
    fn from(format: ParquetDataPageFormat) -> Self {
        match format {
            ParquetDataPageFormat::DataPageV1 => Self::DataPageV1,
            ParquetDataPageFormat::DataPageV2 => Self::DataPageV2,
        }
    }
}

impl From<&Filter> for proto_plan::FilterNode {
    fn from(node: &Filter) -> Self {
        proto_plan::FilterNode {
            predicate: Some(node.predicate.as_ref().into()),
        }
    }
}

impl From<&DynamicScan> for proto_plan::DynamicScanNode {
    fn from(node: &DynamicScan) -> Self {
        proto_plan::DynamicScanNode {
            schema: Some(node.schema.as_ref().into()),
            file_type: proto_plan::FileType::from(node.file_type) as i32,
            base_url: node.base_url.to_string(),
            file_constant_columns: node.file_constant_columns.clone(),
            path_column: Some((&node.path_column).into()),
            file_size_column: Some((&node.file_size_column).into()),
            last_modified_column: Some((&node.last_modified_column).into()),
            dv_column: node.dv_column.as_ref().map(Into::into),
        }
    }
}

impl From<&Aggregate> for proto_plan::AggregateNode {
    fn from(node: &Aggregate) -> Self {
        proto_plan::AggregateNode {
            group_by: convert_vec(&node.group_by),
            aggs: convert_vec(&node.aggs),
            schema: Some(node.schema.as_ref().into()),
        }
    }
}

impl From<&Agg> for proto_plan::Agg {
    fn from(agg: &Agg) -> Self {
        let func = match agg {
            Agg::Min(value) => proto_agg::Func::Min(proto_plan::MinAgg {
                value: Some(value.into()),
            }),
            Agg::Max(value) => proto_agg::Func::Max(proto_plan::MaxAgg {
                value: Some(value.into()),
            }),
            Agg::Sum(value) => proto_agg::Func::Sum(proto_plan::SumAgg {
                value: Some(value.into()),
            }),
            Agg::Count(value) => proto_agg::Func::Count(proto_plan::CountAgg {
                value: Some(value.into()),
            }),
            Agg::CountStar => proto_agg::Func::CountStar(proto_plan::CountStarAgg {}),
            Agg::FirstNonNull(value) => {
                proto_agg::Func::FirstNonNull(proto_plan::FirstNonNullAgg {
                    value: Some(value.into()),
                })
            }
            Agg::MinNonNullBy(operands) => {
                proto_agg::Func::MinNonNullBy(proto_plan::MinNonNullByAgg {
                    value: Some((&operands.value).into()),
                    null_sentinel: Some((&operands.null_sentinel).into()),
                    key: Some((&operands.key).into()),
                })
            }
            Agg::MaxNonNullBy(operands) => {
                proto_agg::Func::MaxNonNullBy(proto_plan::MaxNonNullByAgg {
                    value: Some((&operands.value).into()),
                    null_sentinel: Some((&operands.null_sentinel).into()),
                    key: Some((&operands.key).into()),
                })
            }
        };
        proto_plan::Agg { func: Some(func) }
    }
}

impl From<&SemiJoin> for proto_plan::SemiJoinNode {
    fn from(node: &SemiJoin) -> Self {
        proto_plan::SemiJoinNode {
            inverted: node.inverted,
            keys: convert_vec(&node.keys),
        }
    }
}

impl From<&JoinKey> for proto_plan::JoinKey {
    fn from(key: &JoinKey) -> Self {
        proto_plan::JoinKey {
            probe: Some(key.probe().into()),
            build: Some(key.build().into()),
            key_type: Some(key.key_type().into()),
        }
    }
}

impl From<&JoinKeyType> for proto_plan::JoinKeyType {
    fn from(key_type: &JoinKeyType) -> Self {
        let primitive = |primitive: JoinKeyPrimitive| JoinKeyTypeKind::Primitive(primitive as i32);
        let kind = match key_type {
            JoinKeyType::Boolean => primitive(JoinKeyPrimitive::Boolean),
            JoinKeyType::Byte => primitive(JoinKeyPrimitive::Byte),
            JoinKeyType::Short => primitive(JoinKeyPrimitive::Short),
            JoinKeyType::Integer => primitive(JoinKeyPrimitive::Integer),
            JoinKeyType::Long => primitive(JoinKeyPrimitive::Long),
            JoinKeyType::String => primitive(JoinKeyPrimitive::String),
            JoinKeyType::Struct(fields) => JoinKeyTypeKind::Struct(proto_plan::JoinKeyStructType {
                fields: convert_vec(fields),
            }),
        };
        proto_plan::JoinKeyType { kind: Some(kind) }
    }
}

impl From<&JoinKeyField> for proto_plan::JoinKeyField {
    fn from(field: &JoinKeyField) -> Self {
        proto_plan::JoinKeyField {
            name: field.name.clone(),
            key_type: Some((&field.key_type).into()),
        }
    }
}

impl From<&PrefixSum> for proto_plan::PrefixSumNode {
    fn from(node: &PrefixSum) -> Self {
        proto_plan::PrefixSumNode {
            input: Some((&node.input).into()),
            output: node.output.clone(),
            schema: Some(node.schema.as_ref().into()),
            start: node.start,
        }
    }
}

impl From<FileType> for proto_plan::FileType {
    fn from(file_type: FileType) -> Self {
        match file_type {
            FileType::Parquet => proto_plan::FileType::Parquet,
            FileType::Json => proto_plan::FileType::Json,
        }
    }
}

// === Expressions to Proto ===

impl From<&Expression> for proto_expr::Expression {
    fn from(expr: &Expression) -> Self {
        use proto_expr::expression::Kind;
        let kind = match expr {
            Expression::Literal(scalar) => Kind::Literal(scalar.into()),
            Expression::Column(column) => Kind::Column(column.into()),
            Expression::Predicate(pred) => Kind::Predicate(Box::new(pred.as_ref().into())),
            Expression::Struct(exprs, nullability) => {
                let nullability_predicate =
                    nullability.as_ref().map(|n| Box::new(n.as_ref().into()));
                Kind::StructExpr(Box::new(proto_expr::StructExpression {
                    exprs: convert_expr_vec(exprs),
                    nullability_predicate,
                }))
            }
            Expression::StructPatch(patch) => Kind::Transform(patch.into()),
            Expression::Unary(unary) => Kind::Unary(Box::new(unary.into())),
            Expression::Binary(binary) => Kind::Binary(Box::new(binary.into())),
            Expression::Variadic(variadic) => Kind::Variadic(variadic.into()),
            Expression::Opaque(opaque) => Kind::Opaque(opaque.into()),
            Expression::Unknown(name) => Kind::Unknown(name.clone()),
            Expression::ParseJson(parse_json) => Kind::ParseJson(Box::new(parse_json.into())),
            Expression::MapToStruct(map_to_struct) => {
                Kind::MapToStruct(Box::new(map_to_struct.into()))
            }
            Expression::CaseWhen(case_when) => {
                Kind::CaseWhen(Box::new(proto_expr::CaseWhenExpression {
                    branches: case_when
                        .branches
                        .iter()
                        .map(|(condition, result)| proto_expr::CaseWhenBranch {
                            condition: Some(condition.into()),
                            result: Some(result.into()),
                        })
                        .collect(),
                    else_expr: Some(Box::new(case_when.else_expr.as_ref().into())),
                }))
            }
            // No proto cast node yet; serialize as an opaque unknown.
            Expression::Cast(cast) => Kind::Unknown(cast.unknown_name()),
        };
        proto_expr::Expression { kind: Some(kind) }
    }
}

impl From<&Predicate> for proto_expr::Predicate {
    fn from(pred: &Predicate) -> Self {
        use proto_expr::predicate::Kind;
        let kind = match pred {
            Predicate::BooleanExpression(expr) => Kind::BooleanExpression(Box::new(expr.into())),
            Predicate::Not(inner) => Kind::Not(Box::new(inner.as_ref().into())),
            Predicate::Unary(unary) => Kind::Unary(Box::new(unary.into())),
            Predicate::Binary(binary) => Kind::Binary(Box::new(binary.into())),
            Predicate::Junction(junction) => Kind::Junction(junction.into()),
            Predicate::Opaque(opaque) => Kind::Opaque(opaque.into()),
            // No proto node for Mumbling bitmap lookups; serialize as an opaque unknown.
            Predicate::MumblingBitmapContains(_) => {
                Kind::Unknown(MUMBLING_BITMAP_CONTAINS_NAME.to_string())
            }
            Predicate::Unknown(name) => Kind::Unknown(name.clone()),
        };
        proto_expr::Predicate { kind: Some(kind) }
    }
}

impl From<&ColumnName> for proto_expr::ColumnName {
    fn from(column: &ColumnName) -> Self {
        proto_expr::ColumnName {
            path: column.path().to_vec(),
        }
    }
}

impl From<&UnaryExpression> for proto_expr::UnaryExpression {
    fn from(unary: &UnaryExpression) -> Self {
        proto_expr::UnaryExpression {
            op: proto_expr::UnaryExpressionOp::from(unary.op) as i32,
            expr: Some(Box::new(unary.expr.as_ref().into())),
            to_json_full_precision_timestamps: match unary.op {
                UnaryExpressionOp::ToJson {
                    full_precision_timestamps,
                } => full_precision_timestamps,
                UnaryExpressionOp::UriEncodeFileLocation => false,
                UnaryExpressionOp::MapLen => false,
            },
        }
    }
}

impl From<&BinaryExpression> for proto_expr::BinaryExpression {
    fn from(binary: &BinaryExpression) -> Self {
        proto_expr::BinaryExpression {
            op: proto_expr::BinaryExpressionOp::from(binary.op) as i32,
            left: Some(Box::new(binary.left.as_ref().into())),
            right: Some(Box::new(binary.right.as_ref().into())),
        }
    }
}

impl From<&VariadicExpression> for proto_expr::VariadicExpression {
    fn from(variadic: &VariadicExpression) -> Self {
        proto_expr::VariadicExpression {
            op: proto_expr::VariadicExpressionOp::from(variadic.op) as i32,
            exprs: convert_vec(&variadic.exprs),
        }
    }
}

impl From<&OpaqueExpression> for proto_expr::OpaqueExpression {
    fn from(opaque: &OpaqueExpression) -> Self {
        proto_expr::OpaqueExpression {
            name: opaque.op.name().to_string(),
            exprs: convert_vec(&opaque.exprs),
        }
    }
}

impl From<&ParseJsonExpression> for proto_expr::ParseJsonExpression {
    fn from(parse_json: &ParseJsonExpression) -> Self {
        proto_expr::ParseJsonExpression {
            json_expr: Some(Box::new(parse_json.json_expr.as_ref().into())),
            output_schema: Some(parse_json.output_schema.as_ref().into()),
        }
    }
}

impl From<&MapToStructExpression> for proto_expr::MapToStructExpression {
    fn from(map_to_struct: &MapToStructExpression) -> Self {
        proto_expr::MapToStructExpression {
            map_expr: Some(Box::new(map_to_struct.map_expr.as_ref().into())),
            options: (!map_to_struct.options.is_default()).then(|| (&map_to_struct.options).into()),
        }
    }
}

impl From<&MapToStructOptions> for proto_expr::MapToStructOptions {
    fn from(options: &MapToStructOptions) -> Self {
        Self {
            timestamp_timezone: options.timestamp_timezone().map(ToOwned::to_owned),
        }
    }
}

impl From<&UnaryPredicate> for proto_expr::UnaryPredicate {
    fn from(unary: &UnaryPredicate) -> Self {
        proto_expr::UnaryPredicate {
            op: proto_expr::UnaryPredicateOp::from(unary.op) as i32,
            expr: Some(Box::new(unary.expr.as_ref().into())),
        }
    }
}

impl From<&BinaryPredicate> for proto_expr::BinaryPredicate {
    fn from(binary: &BinaryPredicate) -> Self {
        proto_expr::BinaryPredicate {
            op: proto_expr::BinaryPredicateOp::from(binary.op) as i32,
            left: Some(Box::new(binary.left.as_ref().into())),
            right: Some(Box::new(binary.right.as_ref().into())),
        }
    }
}

impl From<&JunctionPredicate> for proto_expr::JunctionPredicate {
    fn from(junction: &JunctionPredicate) -> Self {
        proto_expr::JunctionPredicate {
            op: proto_expr::JunctionPredicateOp::from(junction.op) as i32,
            preds: convert_vec(&junction.preds),
        }
    }
}

impl From<&OpaquePredicate> for proto_expr::OpaquePredicate {
    fn from(opaque: &OpaquePredicate) -> Self {
        proto_expr::OpaquePredicate {
            name: opaque.op.name().to_string(),
            exprs: convert_vec(&opaque.exprs),
        }
    }
}

// The proto `Transform` struct mirrors `ExpressionStructPatch`.
impl From<&ExpressionStructPatch> for proto_expr::Transform {
    fn from(patch: &ExpressionStructPatch) -> Self {
        let field_transforms = patch
            .field_patches
            .iter()
            .map(|(name, field_patch)| (name.clone(), field_patch.into()))
            .collect();
        proto_expr::Transform {
            input_path: patch.input_path.as_ref().map(Into::into),
            field_transforms,
            prepended_fields: convert_expr_vec(&patch.prepended_fields),
            appended_fields: convert_expr_vec(&patch.appended_fields),
        }
    }
}

// The proto `FieldTransform` struct mirrors `ExpressionFieldPatch`.
impl From<&ExpressionFieldPatch> for proto_expr::FieldTransform {
    fn from(field_patch: &ExpressionFieldPatch) -> Self {
        proto_expr::FieldTransform {
            exprs: convert_expr_vec(&field_patch.insertions),
            is_replace: !field_patch.keep_input,
            optional: field_patch.optional,
        }
    }
}

impl From<UnaryExpressionOp> for proto_expr::UnaryExpressionOp {
    fn from(op: UnaryExpressionOp) -> Self {
        match op {
            UnaryExpressionOp::ToJson { .. } => proto_expr::UnaryExpressionOp::ToJson,
            UnaryExpressionOp::UriEncodeFileLocation => {
                proto_expr::UnaryExpressionOp::UriEncodeFileLocation
            }
            UnaryExpressionOp::MapLen => proto_expr::UnaryExpressionOp::MapLen,
        }
    }
}

impl From<BinaryExpressionOp> for proto_expr::BinaryExpressionOp {
    fn from(op: BinaryExpressionOp) -> Self {
        match op {
            BinaryExpressionOp::Plus => proto_expr::BinaryExpressionOp::Plus,
            BinaryExpressionOp::Minus => proto_expr::BinaryExpressionOp::Minus,
            BinaryExpressionOp::Multiply => proto_expr::BinaryExpressionOp::Multiply,
            BinaryExpressionOp::Divide => proto_expr::BinaryExpressionOp::Divide,
        }
    }
}

impl From<VariadicExpressionOp> for proto_expr::VariadicExpressionOp {
    fn from(op: VariadicExpressionOp) -> Self {
        match op {
            VariadicExpressionOp::Coalesce => proto_expr::VariadicExpressionOp::Coalesce,
            VariadicExpressionOp::Array => proto_expr::VariadicExpressionOp::Array,
        }
    }
}

impl From<UnaryPredicateOp> for proto_expr::UnaryPredicateOp {
    fn from(op: UnaryPredicateOp) -> Self {
        match op {
            UnaryPredicateOp::IsNull => proto_expr::UnaryPredicateOp::IsNull,
            UnaryPredicateOp::HasUriScheme => proto_expr::UnaryPredicateOp::HasUriScheme,
        }
    }
}

impl From<BinaryPredicateOp> for proto_expr::BinaryPredicateOp {
    fn from(op: BinaryPredicateOp) -> Self {
        match op {
            BinaryPredicateOp::LessThan => proto_expr::BinaryPredicateOp::LessThan,
            BinaryPredicateOp::GreaterThan => proto_expr::BinaryPredicateOp::GreaterThan,
            BinaryPredicateOp::Equal => proto_expr::BinaryPredicateOp::Equal,
            BinaryPredicateOp::Distinct => proto_expr::BinaryPredicateOp::Distinct,
            BinaryPredicateOp::In => proto_expr::BinaryPredicateOp::In,
            BinaryPredicateOp::MapHasKey => proto_expr::BinaryPredicateOp::MapHasKey,
        }
    }
}

impl From<JunctionPredicateOp> for proto_expr::JunctionPredicateOp {
    fn from(op: JunctionPredicateOp) -> Self {
        match op {
            JunctionPredicateOp::And => proto_expr::JunctionPredicateOp::And,
            JunctionPredicateOp::Or => proto_expr::JunctionPredicateOp::Or,
        }
    }
}

// === Scalars to Proto ===

impl From<&Scalar> for proto_expr::Scalar {
    fn from(scalar: &Scalar) -> Self {
        use proto_expr::scalar::Value;
        let value = match scalar {
            Scalar::Integer(v) => Value::Integer(*v),
            Scalar::Long(v) => Value::Long(*v),
            Scalar::Short(v) => Value::Short(*v as i32),
            Scalar::Byte(v) => Value::Byte(*v as i32),
            Scalar::Float(v) => Value::Float(*v),
            Scalar::Double(v) => Value::Double(*v),
            Scalar::String(v) => Value::String(v.clone()),
            Scalar::Boolean(v) => Value::Boolean(*v),
            Scalar::Timestamp(v) => Value::Timestamp(*v),
            Scalar::TimestampNtz(v) => Value::TimestampNtz(*v),
            Scalar::IntervalYearMonth(v) => Value::IntervalYearMonth(v.months()),
            Scalar::IntervalDayTime(v) => Value::IntervalDayTime(v.micros()),
            Scalar::Date(v) => Value::Date(*v),
            Scalar::Binary(v) => Value::Binary(v.clone()),
            Scalar::Decimal(decimal) => Value::Decimal(decimal.into()),
            Scalar::Null(data_type) => Value::Null(data_type.into()),
            Scalar::Struct(struct_data) => Value::Struct(struct_data.into()),
            Scalar::Array(array_data) => Value::Array(array_data.into()),
            Scalar::Map(map_data) => Value::Map(map_data.into()),
        };
        proto_expr::Scalar { value: Some(value) }
    }
}

impl From<&DecimalData> for proto_expr::DecimalData {
    fn from(decimal: &DecimalData) -> Self {
        proto_expr::DecimalData {
            bits: decimal.bits().to_be_bytes().to_vec(),
            decimal_type: Some((*decimal.ty()).into()),
        }
    }
}

impl proto_expr::StructData {
    /// Decodes a struct of primitive fields into named scalar values.
    ///
    /// Rejects unequal field/value counts, duplicate names, missing or mismatched types, and
    /// NULL values for non-nullable fields. Nested fields and values are unsupported.
    pub fn try_into_primitive_map(self) -> KernelResult<HashMap<String, Scalar>> {
        if self.fields.len() != self.values.len() {
            return Err(KernelError::generic(
                "Struct fields and values must have equal lengths",
            ));
        }
        let mut values = HashMap::with_capacity(self.fields.len());
        for (field, value) in self.fields.into_iter().zip(self.values) {
            let field = StructField::try_from(field)?;
            let value = value.try_into_scalar(field.data_type())?;
            if !field.is_nullable() && value.is_null() {
                return Err(KernelError::generic(format!(
                    "Non-nullable field {} cannot be NULL",
                    field.name()
                )));
            }
            if values.insert(field.name().clone(), value).is_some() {
                return Err(KernelError::generic(format!(
                    "Duplicate struct field {}",
                    field.name()
                )));
            }
        }
        Ok(values)
    }
}

impl proto_expr::Scalar {
    /// Decodes a primitive scalar, checking its declared type and narrow integer ranges.
    ///
    /// `expected` supplies the interval qualifier absent from the scalar payload. Nested values
    /// and types are unsupported. Field nullability is checked by the enclosing struct conversion.
    pub fn try_into_scalar(self, expected: &DataType) -> KernelResult<Scalar> {
        if !matches!(expected, DataType::Primitive(_)) {
            return Err(KernelError::unsupported(
                "Only primitive scalar types are supported",
            ));
        }
        let value = self
            .value
            .ok_or_else(|| KernelError::generic("Scalar is missing its value"))?;
        let scalar = match value {
            Value::Integer(v) => Scalar::Integer(v),
            Value::Long(v) => Scalar::Long(v),
            Value::Short(v) => Scalar::Short(v.try_into().map_err(KernelError::generic_err)?),
            Value::Byte(v) => Scalar::Byte(v.try_into().map_err(KernelError::generic_err)?),
            Value::Float(v) => Scalar::Float(v),
            Value::Double(v) => Scalar::Double(v),
            Value::String(v) => Scalar::String(v),
            Value::Boolean(v) => Scalar::Boolean(v),
            Value::Timestamp(v) => Scalar::Timestamp(v),
            Value::TimestampNtz(v) => Scalar::TimestampNtz(v),
            Value::Date(v) => Scalar::Date(v),
            Value::Binary(v) => Scalar::Binary(v),
            Value::Null(ty) => Scalar::Null(ty.try_into()?),
            Value::Decimal(v) => {
                let ty = v
                    .decimal_type
                    .ok_or_else(|| KernelError::generic("Decimal is missing its type"))?;
                if v.bits.is_empty() || v.bits.len() > 16 {
                    return Err(KernelError::generic("Decimal must contain 1 to 16 bytes"));
                }
                let mut bits = if v.bits[0] & 0x80 != 0 {
                    [0xff; 16]
                } else {
                    [0; 16]
                };
                bits[16 - v.bits.len()..].copy_from_slice(&v.bits);
                Scalar::Decimal(DecimalData::try_new(
                    i128::from_be_bytes(bits),
                    ty.try_into()?,
                )?)
            }
            Value::IntervalYearMonth(v) => match expected {
                DataType::Primitive(PrimitiveType::IntervalYearMonth(ty)) => {
                    Scalar::interval_year_month(v, *ty)?
                }
                _ => {
                    return Err(KernelError::generic("Interval does not match field type"));
                }
            },
            Value::IntervalDayTime(v) => match expected {
                DataType::Primitive(PrimitiveType::IntervalDayTime(ty)) => {
                    Scalar::interval_day_time(v, *ty)?
                }
                _ => {
                    return Err(KernelError::generic("Interval does not match field type"));
                }
            },
            Value::Struct(_) | Value::Array(_) | Value::Map(_) => {
                return Err(KernelError::unsupported(
                    "Nested scalar values are unsupported",
                ));
            }
        };
        if scalar.data_type() != *expected {
            return Err(KernelError::generic(format!(
                "Scalar type {} does not match expected type {expected}",
                scalar.data_type()
            )));
        }
        Ok(scalar)
    }
}

impl From<&StructData> for proto_expr::StructData {
    fn from(struct_data: &StructData) -> Self {
        proto_expr::StructData {
            fields: struct_data.fields().map(Into::into).collect(),
            values: convert_vec(struct_data.values()),
        }
    }
}

impl From<&ArrayData> for proto_expr::ArrayData {
    fn from(array_data: &ArrayData) -> Self {
        proto_expr::ArrayData {
            array_type: Some(array_data.array_type().into()),
            elements: convert_vec(array_data.array_elements()),
        }
    }
}

impl From<&MapData> for proto_expr::MapData {
    fn from(map_data: &MapData) -> Self {
        let pairs = map_data
            .pairs()
            .iter()
            .map(|(key, value)| proto_expr::MapEntry {
                key: Some(key.into()),
                value: Some(value.into()),
            })
            .collect();
        proto_expr::MapData {
            map_type: Some(map_data.map_type().into()),
            pairs,
        }
    }
}

// === Schema to Proto ===

impl From<&DataType> for proto_schema::DataType {
    fn from(data_type: &DataType) -> Self {
        let kind = match data_type {
            DataType::Primitive(primitive) => DataTypeKind::Primitive(primitive.into()),
            DataType::Array(array) => DataTypeKind::Array(Box::new(array.as_ref().into())),
            DataType::Struct(struct_type) => DataTypeKind::Struct(struct_type.as_ref().into()),
            DataType::Map(map) => DataTypeKind::Map(Box::new(map.as_ref().into())),
            // The proto `VariantType` is intentionally empty: variants are opaque on the wire.
            DataType::Variant(_) => DataTypeKind::Variant(proto_schema::VariantType {}),
            #[cfg(feature = "udt-in-dev")]
            DataType::UserDefined(udt) => {
                DataTypeKind::UserDefined(Box::new(proto_schema::UserDefinedType {
                    sql_type: Some(Box::new(udt.sql_type().into())),
                    annotation: udt
                        .annotation()
                        .iter()
                        .map(|(key, value)| {
                            (
                                key.clone(),
                                proto_schema::UserDefinedAnnotationValue {
                                    value: value.clone(),
                                },
                            )
                        })
                        .collect(),
                }))
            }
            // The proto `FileType` is empty: a `file` has a fixed, canonical set of sub-fields, so
            // the type identity alone is enough to reconstruct it.
            DataType::File(_) => DataTypeKind::File(proto_schema::FileType {}),
        };
        proto_schema::DataType { kind: Some(kind) }
    }
}

impl From<&PrimitiveType> for proto_schema::PrimitiveType {
    fn from(primitive: &PrimitiveType) -> Self {
        let kind = match primitive {
            PrimitiveType::String => PrimitiveTypeKind::Simple(Simple::String as i32),
            PrimitiveType::Long => PrimitiveTypeKind::Simple(Simple::Long as i32),
            PrimitiveType::Integer => PrimitiveTypeKind::Simple(Simple::Integer as i32),
            PrimitiveType::Short => PrimitiveTypeKind::Simple(Simple::Short as i32),
            PrimitiveType::Byte => PrimitiveTypeKind::Simple(Simple::Byte as i32),
            PrimitiveType::Float => PrimitiveTypeKind::Simple(Simple::Float as i32),
            PrimitiveType::Double => PrimitiveTypeKind::Simple(Simple::Double as i32),
            PrimitiveType::Boolean => PrimitiveTypeKind::Simple(Simple::Boolean as i32),
            PrimitiveType::Binary => PrimitiveTypeKind::Simple(Simple::Binary as i32),
            PrimitiveType::Date => PrimitiveTypeKind::Simple(Simple::Date as i32),
            PrimitiveType::Timestamp => PrimitiveTypeKind::Simple(Simple::Timestamp as i32),
            PrimitiveType::TimestampNtz => PrimitiveTypeKind::Simple(Simple::TimestampNtz as i32),
            PrimitiveType::Decimal(decimal) => PrimitiveTypeKind::Decimal((*decimal).into()),
            #[cfg(feature = "geo-type-in-dev")]
            PrimitiveType::Geometry(geometry) => {
                PrimitiveTypeKind::Geometry(geometry.as_ref().into())
            }
            #[cfg(feature = "geo-type-in-dev")]
            PrimitiveType::Geography(geography) => {
                PrimitiveTypeKind::Geography(geography.as_ref().into())
            }
            PrimitiveType::Void => PrimitiveTypeKind::Simple(Simple::Void as i32),
            PrimitiveType::IntervalYearMonth(_) => {
                // The proto tag carries no qualifier; decoding reconstructs the full-range type.
                PrimitiveTypeKind::Simple(Simple::IntervalYearMonth as i32)
            }
            PrimitiveType::IntervalDayTime(_) => {
                PrimitiveTypeKind::Simple(Simple::IntervalDayTime as i32)
            }
        };
        proto_schema::PrimitiveType { kind: Some(kind) }
    }
}

impl From<DecimalType> for proto_schema::DecimalType {
    fn from(decimal: DecimalType) -> Self {
        proto_schema::DecimalType {
            precision: u32::from(decimal.precision()),
            scale: u32::from(decimal.scale()),
        }
    }
}

#[cfg(feature = "geo-type-in-dev")]
impl From<&GeometryType> for proto_schema::GeometryType {
    fn from(geometry: &GeometryType) -> Self {
        proto_schema::GeometryType {
            crs: geometry.crs().to_string(),
        }
    }
}

#[cfg(feature = "geo-type-in-dev")]
impl From<&GeographyType> for proto_schema::GeographyType {
    fn from(geography: &GeographyType) -> Self {
        proto_schema::GeographyType {
            crs: geography.crs().to_string(),
            algorithm: EdgeAlgo::from(geography.algorithm()) as i32,
        }
    }
}

#[cfg(feature = "geo-type-in-dev")]
impl From<&EdgeInterpolationAlgorithm> for EdgeAlgo {
    fn from(algorithm: &EdgeInterpolationAlgorithm) -> Self {
        match algorithm {
            EdgeInterpolationAlgorithm::Spherical => EdgeAlgo::Spherical,
            EdgeInterpolationAlgorithm::Vincenty => EdgeAlgo::Vincenty,
            EdgeInterpolationAlgorithm::Thomas => EdgeAlgo::Thomas,
            EdgeInterpolationAlgorithm::Andoyer => EdgeAlgo::Andoyer,
            EdgeInterpolationAlgorithm::Karney => EdgeAlgo::Karney,
        }
    }
}

impl From<&ArrayType> for proto_schema::ArrayType {
    fn from(array: &ArrayType) -> Self {
        proto_schema::ArrayType {
            element_type: Some(Box::new(array.element_type().into())),
            contains_null: array.contains_null(),
        }
    }
}

impl From<&MapType> for proto_schema::MapType {
    fn from(map: &MapType) -> Self {
        proto_schema::MapType {
            key_type: Some(Box::new(map.key_type().into())),
            value_type: Some(Box::new(map.value_type().into())),
            value_contains_null: map.value_contains_null(),
        }
    }
}

impl From<&StructType> for proto_schema::StructType {
    fn from(struct_type: &StructType) -> Self {
        proto_schema::StructType {
            fields: struct_type.fields().map(Into::into).collect(),
        }
    }
}

impl From<&StructField> for proto_schema::StructField {
    fn from(field: &StructField) -> Self {
        let metadata = field
            .metadata
            .iter()
            .map(|(key, value)| (key.to_string(), value.into()))
            .collect();
        proto_schema::StructField {
            name: field.name.clone(),
            data_type: Some((&field.data_type).into()),
            nullable: field.nullable,
            metadata,
        }
    }
}

impl From<&MetadataValue> for proto_schema::MetadataValue {
    fn from(metadata: &MetadataValue) -> Self {
        let value = match metadata {
            MetadataValue::Number(n) => MetadataValueKind::Number(*n),
            MetadataValue::String(s) => MetadataValueKind::String(s.clone()),
            MetadataValue::Boolean(b) => MetadataValueKind::Boolean(*b),
            MetadataValue::Other(json) => MetadataValueKind::OtherJson(json.to_string()),
        };
        proto_schema::MetadataValue { value: Some(value) }
    }
}

// === Schema from Proto ===

impl TryFrom<proto_schema::StructType> for StructType {
    type Error = KernelError;
    fn try_from(proto: proto_schema::StructType) -> KernelResult<Self> {
        let fields = proto
            .fields
            .into_iter()
            .map(StructField::try_from)
            .collect::<KernelResult<Vec<_>>>()?;
        StructType::try_new(fields)
    }
}

impl TryFrom<proto_schema::StructField> for StructField {
    type Error = KernelError;

    fn try_from(proto: proto_schema::StructField) -> KernelResult<Self> {
        let data_type = proto
            .data_type
            .ok_or_else(|| KernelError::schema("StructField proto missing data_type"))?;
        let metadata = proto
            .metadata
            .into_iter()
            .map(|(key, value)| Ok::<_, KernelError>((key.into(), MetadataValue::try_from(value)?)))
            .collect::<KernelResult<std::collections::HashMap<_, _>>>()?;
        Ok(StructField {
            name: proto.name,
            data_type: DataType::try_from(data_type)?,
            nullable: proto.nullable,
            metadata,
        })
    }
}

impl TryFrom<proto_schema::DataType> for DataType {
    type Error = KernelError;
    fn try_from(proto: proto_schema::DataType) -> KernelResult<Self> {
        let kind = proto
            .kind
            .ok_or_else(|| KernelError::schema("DataType proto missing kind"))?;
        let data_type = match kind {
            DataTypeKind::Primitive(primitive) => DataType::Primitive(primitive.try_into()?),
            DataTypeKind::Array(array) => DataType::from(ArrayType::try_from(*array)?),
            DataTypeKind::Struct(struct_type) => DataType::from(StructType::try_from(struct_type)?),
            DataTypeKind::Map(map) => DataType::from(MapType::try_from(*map)?),
            // Kernel does not support shredded variants, so always decode as unshredded.
            DataTypeKind::Variant(_) => DataType::unshredded_variant(),
            DataTypeKind::UserDefined(udt) => {
                #[cfg(feature = "udt-in-dev")]
                {
                    let sql_type = DataType::try_from(
                        *udt.sql_type
                            .ok_or_else(|| KernelError::schema("UDT proto missing sql_type"))?,
                    )?;
                    let annotation = udt
                        .annotation
                        .into_iter()
                        .map(|(key, value)| (key, value.value))
                        .collect();
                    let udt = crate::schema::UserDefinedType::try_new(sql_type, annotation)?;
                    DataType::UserDefined(udt)
                }
                #[cfg(not(feature = "udt-in-dev"))]
                {
                    let _ = udt;
                    return Err(KernelError::unsupported("UDT requires udt-in-dev"));
                }
            }
            DataTypeKind::File(_) => DataType::file_type(),
        };
        Ok(data_type)
    }
}

impl TryFrom<proto_schema::PrimitiveType> for PrimitiveType {
    type Error = KernelError;
    fn try_from(proto: proto_schema::PrimitiveType) -> KernelResult<Self> {
        let kind = proto
            .kind
            .ok_or_else(|| KernelError::schema("PrimitiveType proto missing kind"))?;
        let primitive = match kind {
            PrimitiveTypeKind::Simple(simple) => {
                let simple = Simple::try_from(simple).map_err(|_| {
                    KernelError::schema(format!("unknown SimplePrimitiveType value: {simple}"))
                })?;
                match simple {
                    Simple::String => PrimitiveType::String,
                    Simple::Long => PrimitiveType::Long,
                    Simple::Integer => PrimitiveType::Integer,
                    Simple::Short => PrimitiveType::Short,
                    Simple::Byte => PrimitiveType::Byte,
                    Simple::Float => PrimitiveType::Float,
                    Simple::Double => PrimitiveType::Double,
                    Simple::Boolean => PrimitiveType::Boolean,
                    Simple::Binary => PrimitiveType::Binary,
                    Simple::Date => PrimitiveType::Date,
                    Simple::Timestamp => PrimitiveType::Timestamp,
                    Simple::TimestampNtz => PrimitiveType::TimestampNtz,
                    Simple::Void => PrimitiveType::Void,
                    Simple::IntervalYearMonth => PrimitiveType::interval_year_month(
                        IntervalYearToMonthType::IntervalYearToMonth,
                    ),
                    Simple::IntervalDayTime => PrimitiveType::interval_day_time(
                        IntervalDayToSecondType::IntervalDayToSecond,
                    ),
                    Simple::Unspecified => {
                        return Err(KernelError::schema("SimplePrimitiveType is unspecified"));
                    }
                }
            }
            PrimitiveTypeKind::Decimal(decimal) => PrimitiveType::Decimal(decimal.try_into()?),
            #[cfg(feature = "geo-type-in-dev")]
            PrimitiveTypeKind::Geometry(geometry) => {
                PrimitiveType::Geometry(Box::new(geometry.try_into()?))
            }
            #[cfg(feature = "geo-type-in-dev")]
            PrimitiveTypeKind::Geography(geography) => {
                PrimitiveType::Geography(Box::new(geography.try_into()?))
            }
            // The proto oneof always carries the geo variants, but kernel only knows how to decode
            // them when the geo feature is enabled.
            #[cfg(not(feature = "geo-type-in-dev"))]
            PrimitiveTypeKind::Geometry(_) | PrimitiveTypeKind::Geography(_) => {
                return Err(KernelError::schema(
                    "geometry/geography types require the 'geo-type-in-dev' feature",
                ));
            }
        };
        Ok(primitive)
    }
}

impl TryFrom<proto_schema::DecimalType> for DecimalType {
    type Error = KernelError;
    fn try_from(proto: proto_schema::DecimalType) -> KernelResult<Self> {
        let precision = u8::try_from(proto.precision).map_err(|_| {
            KernelError::invalid_decimal(format!("precision out of range: {}", proto.precision))
        })?;
        let scale = u8::try_from(proto.scale).map_err(|_| {
            KernelError::invalid_decimal(format!("scale out of range: {}", proto.scale))
        })?;
        DecimalType::try_new(precision, scale)
    }
}

#[cfg(feature = "geo-type-in-dev")]
impl TryFrom<proto_schema::GeometryType> for GeometryType {
    type Error = KernelError;
    fn try_from(proto: proto_schema::GeometryType) -> KernelResult<Self> {
        GeometryType::try_new(&proto.crs)
    }
}

#[cfg(feature = "geo-type-in-dev")]
impl TryFrom<proto_schema::GeographyType> for GeographyType {
    type Error = KernelError;
    fn try_from(proto: proto_schema::GeographyType) -> KernelResult<Self> {
        let algorithm = EdgeAlgo::try_from(proto.algorithm)
            .map_err(|_| {
                KernelError::invalid_geo_params(format!(
                    "unknown EdgeInterpolationAlgorithm value: {}",
                    proto.algorithm
                ))
            })?
            .try_into()?;
        GeographyType::try_new(&proto.crs, algorithm)
    }
}

#[cfg(feature = "geo-type-in-dev")]
impl TryFrom<EdgeAlgo> for EdgeInterpolationAlgorithm {
    type Error = KernelError;
    fn try_from(proto: EdgeAlgo) -> KernelResult<Self> {
        let algorithm = match proto {
            EdgeAlgo::Spherical => EdgeInterpolationAlgorithm::Spherical,
            EdgeAlgo::Vincenty => EdgeInterpolationAlgorithm::Vincenty,
            EdgeAlgo::Thomas => EdgeInterpolationAlgorithm::Thomas,
            EdgeAlgo::Andoyer => EdgeInterpolationAlgorithm::Andoyer,
            EdgeAlgo::Karney => EdgeInterpolationAlgorithm::Karney,
            EdgeAlgo::Unspecified => {
                return Err(KernelError::invalid_geo_params(
                    "EdgeInterpolationAlgorithm is unspecified",
                ));
            }
        };
        Ok(algorithm)
    }
}

impl TryFrom<proto_schema::ArrayType> for ArrayType {
    type Error = KernelError;
    fn try_from(proto: proto_schema::ArrayType) -> KernelResult<Self> {
        let element_type = proto
            .element_type
            .ok_or_else(|| KernelError::schema("ArrayType proto missing element_type"))?;
        Ok(ArrayType::new(
            DataType::try_from(*element_type)?,
            proto.contains_null,
        ))
    }
}

impl TryFrom<proto_schema::MapType> for MapType {
    type Error = KernelError;
    fn try_from(proto: proto_schema::MapType) -> KernelResult<Self> {
        let key_type = proto
            .key_type
            .ok_or_else(|| KernelError::schema("MapType proto missing key_type"))?;
        let value_type = proto
            .value_type
            .ok_or_else(|| KernelError::schema("MapType proto missing value_type"))?;
        Ok(MapType::new(
            DataType::try_from(*key_type)?,
            DataType::try_from(*value_type)?,
            proto.value_contains_null,
        ))
    }
}

impl TryFrom<proto_schema::MetadataValue> for MetadataValue {
    type Error = KernelError;
    fn try_from(proto: proto_schema::MetadataValue) -> KernelResult<Self> {
        let value = proto
            .value
            .ok_or_else(|| KernelError::schema("MetadataValue proto missing value"))?;
        let metadata = match value {
            MetadataValueKind::Number(n) => MetadataValue::Number(n),
            MetadataValueKind::String(s) => MetadataValue::String(s),
            MetadataValueKind::Boolean(b) => MetadataValue::Boolean(b),
            MetadataValueKind::OtherJson(json) => {
                MetadataValue::Other(serde_json::from_str(&json)?)
            }
        };
        Ok(metadata)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use rstest::rstest;
    use url::Url;

    #[cfg(feature = "geo-type-in-dev")]
    use super::EdgeAlgo;
    use super::{JoinKeyPrimitive, JoinKeyTypeKind};
    use crate::actions::deletion_vector::DeletionVectorDescriptor;
    use crate::expressions::{
        ArrayData, BinaryExpressionOp, BinaryPredicateOp, ColumnName, DecimalData, Expression,
        ExpressionStructPatchBuilder, JunctionPredicateOp, MapData, MapToStructOptions,
        OpaqueExpressionOp, OpaquePredicateOp, Predicate, Scalar, ScalarExpressionEvaluator,
        StructData, UnaryExpressionOp, UnaryPredicateOp, VariadicExpressionOp, col, column_name,
        expr, lit,
    };
    use crate::kernel_predicates::{
        DirectDataSkippingPredicateEvaluator, DirectPredicateEvaluator,
        IndirectDataSkippingPredicateEvaluator,
    };
    use crate::mumbling::tests::encode_positions;
    use crate::plans::ir::nodes::{
        Agg, Aggregate, DynamicScan, FILE_META_SCHEMA, FileType, Filter, JoinKey, JoinKeyField,
        JoinKeyType, Operator, ParquetDataPageFormat, PrefixSum, Project, RelationRef, ScanFile,
        ScanJson, ScanParquet, SemiJoin, StatsAgg, UnionAll, Values, WriteJson, WriteParquet,
        WriteParquetFiles,
    };
    use crate::plans::ir::plan::{Plan, PlanNode};
    use crate::plans::proto::expressions::expression::Kind as ExprKind;
    use crate::plans::proto::expressions::predicate::Kind as PredKind;
    use crate::plans::proto::{
        expressions as proto_expr, operation as proto_op, plan as proto_plan,
        schema as proto_schema,
    };
    use crate::plans::{FileNamer, IoOperation, Operation, PlanBuilder};
    use crate::schema::{
        ArrayType, DataType, DecimalType, IntervalDayToSecondType, IntervalYearToMonthType,
        MapType, MetadataValue, PrimitiveType, SchemaRef, StructField, StructType, ToSchema as _,
        schema, schema_ref,
    };
    #[cfg(feature = "geo-type-in-dev")]
    use crate::schema::{EdgeInterpolationAlgorithm, GeographyType, GeometryType};
    use crate::table_properties::ParquetCompressionCodec;
    use crate::{FileMeta, FileSlice, KernelResult};

    // === Test helpers ===

    #[derive(Debug, PartialEq)]
    struct TestOpaqueExprOp;

    impl OpaqueExpressionOp for TestOpaqueExprOp {
        fn name(&self) -> &str {
            "test_opaque_expr"
        }
        fn eval_expr_scalar(
            &self,
            _eval_expr: &ScalarExpressionEvaluator<'_>,
            _exprs: &[Expression],
        ) -> KernelResult<Scalar> {
            Ok(Scalar::Integer(0))
        }
    }

    #[derive(Debug, PartialEq)]
    struct TestOpaquePredOp;

    impl OpaquePredicateOp for TestOpaquePredOp {
        fn name(&self) -> &str {
            "test_opaque_pred"
        }
        fn eval_pred_scalar(
            &self,
            _eval_expr: &ScalarExpressionEvaluator<'_>,
            _eval_pred: &DirectPredicateEvaluator<'_>,
            _exprs: &[Expression],
            _inverted: bool,
        ) -> KernelResult<Option<bool>> {
            Ok(Some(true))
        }
        fn eval_as_data_skipping_predicate(
            &self,
            _evaluator: &DirectDataSkippingPredicateEvaluator<'_>,
            _exprs: &[Expression],
            _inverted: bool,
        ) -> Option<bool> {
            None
        }
        fn as_data_skipping_predicate(
            &self,
            _evaluator: &IndirectDataSkippingPredicateEvaluator<'_>,
            _exprs: &[Expression],
            _inverted: bool,
        ) -> Option<Predicate> {
            None
        }
    }

    fn sample_file_meta() -> FileMeta {
        FileMeta {
            location: Url::parse("memory:///table/part-0.parquet").unwrap(),
            last_modified: 123,
            size: 456,
        }
    }

    fn sample_schema() -> SchemaRef {
        schema_ref! { nullable "id": INTEGER }
    }

    fn decode(op: &Operation) -> proto_op::Operation {
        let bytes = op.to_proto_bytes();
        prost::Message::decode(bytes.as_slice()).expect("decode succeeds")
    }

    fn io_op(op: &Operation) -> proto_op::io_operation::Op {
        let Some(proto_op::operation::Op::Io(io)) = decode(op).op else {
            panic!("expected an IoOperation");
        };
        io.op.expect("io op present")
    }

    fn expr_kind_of(expr: Expression) -> proto_expr::expression::Kind {
        proto_expr::Expression::from(&expr)
            .kind
            .expect("expression kind present")
    }

    fn pred_kind_of(pred: Predicate) -> proto_expr::predicate::Kind {
        proto_expr::Predicate::from(&pred)
            .kind
            .expect("predicate kind present")
    }

    fn scalar_value_of(scalar: Scalar) -> proto_expr::scalar::Value {
        proto_expr::Scalar::from(&scalar)
            .value
            .expect("scalar value present")
    }

    // === Operation / IoOperation ===

    #[rstest]
    #[case(
        Operation::IoOperation(IoOperation::head_file(Url::parse("memory:///h").unwrap())),
        "io"
    )]
    #[case(Operation::QueryPlan(Plan { schema: sample_schema(), nodes: vec![] }), "query_plan")]
    fn from_operation(#[case] op: Operation, #[case] expected: &str) {
        use proto_op::operation::Op;
        let kind = match decode(&op).op.unwrap() {
            Op::Io(_) => "io",
            Op::QueryPlan(_) => "query_plan",
        };
        assert_eq!(kind, expected);
    }

    #[test]
    fn from_io_operation_file_listing() {
        let url = "memory:///table/";
        let end = "memory:///table/:";
        let op = Operation::IoOperation(IoOperation::file_listing(
            Url::parse(url).unwrap(),
            Some(Url::parse(end).unwrap()),
        ));
        let proto_op::io_operation::Op::FileListing(file_listing) = io_op(&op) else {
            panic!("expected FileListing");
        };
        assert_eq!(file_listing.url, url);
        assert_eq!(file_listing.end.as_deref(), Some(end));
    }

    #[test]
    fn from_io_operation_read_bytes() {
        let files = vec![
            (Url::parse("memory:///a").unwrap(), Some(0u64..10u64)),
            (Url::parse("memory:///b").unwrap(), None),
        ];
        let op = Operation::IoOperation(IoOperation::read_bytes(files));
        let proto_op::io_operation::Op::ReadBytes(read_bytes) = io_op(&op) else {
            panic!("expected ReadBytes");
        };
        assert_eq!(read_bytes.files.len(), 2);
        assert_eq!(read_bytes.files[0].url, "memory:///a");
    }

    #[test]
    fn from_io_operation_write_bytes() {
        let op = Operation::IoOperation(IoOperation::write_bytes(
            Url::parse("memory:///out").unwrap(),
            Bytes::from_static(b"hello"),
            true,
        ));
        let proto_op::io_operation::Op::WriteBytes(write_bytes) = io_op(&op) else {
            panic!("expected WriteBytes");
        };
        assert_eq!(write_bytes.url, "memory:///out");
        assert_eq!(write_bytes.data, b"hello");
        assert!(write_bytes.overwrite);
    }

    #[test]
    fn from_io_operation_head_file() {
        let op = Operation::IoOperation(IoOperation::head_file(
            Url::parse("memory:///head").unwrap(),
        ));
        let proto_op::io_operation::Op::HeadFile(head_file) = io_op(&op) else {
            panic!("expected HeadFile");
        };
        assert_eq!(head_file.url, "memory:///head");
    }

    #[test]
    fn from_io_operation_atomic_copy() {
        let op = Operation::IoOperation(IoOperation::atomic_copy(
            Url::parse("memory:///src").unwrap(),
            Url::parse("memory:///dst").unwrap(),
        ));
        let proto_op::io_operation::Op::AtomicCopy(atomic_copy) = io_op(&op) else {
            panic!("expected AtomicCopy");
        };
        assert_eq!(atomic_copy.source, "memory:///src");
        assert_eq!(atomic_copy.destination, "memory:///dst");
    }

    #[test]
    fn from_io_operation_parquet_footer() {
        let op = Operation::IoOperation(IoOperation::parquet_footer(sample_file_meta()));
        let proto_op::io_operation::Op::ParquetFooter(parquet_footer) = io_op(&op) else {
            panic!("expected ParquetFooter");
        };
        let file = parquet_footer.file.expect("file meta present");
        assert_eq!(file.location, "memory:///table/part-0.parquet");
        assert_eq!(file.size, 456);
        assert_eq!(file.last_modified, 123);
    }

    #[rstest]
    #[case(Some(0u64..10u64), Some(0), Some(10))]
    #[case(None, None, None)]
    fn from_file_slice(
        #[case] range: Option<std::ops::Range<u64>>,
        #[case] expected_start: Option<u64>,
        #[case] expected_end: Option<u64>,
    ) {
        let slice: FileSlice = (Url::parse("memory:///a").unwrap(), range);
        let proto = proto_op::FileSlice::from(&slice);
        assert_eq!(proto.url, "memory:///a");
        assert_eq!(proto.range_start, expected_start);
        assert_eq!(proto.range_end, expected_end);
    }

    #[test]
    fn from_file_meta() {
        let proto = proto_plan::FileMeta::from(&sample_file_meta());
        assert_eq!(proto.location, "memory:///table/part-0.parquet");
        assert_eq!(proto.size, 456);
        assert_eq!(proto.last_modified, 123);
    }

    // === Plan / nodes ===

    #[test]
    fn from_plan() {
        let schema = schema_ref! {
            nullable "id": INTEGER,
            not_null "name": STRING,
        };
        let plan = Plan {
            schema: schema.clone(),
            nodes: vec![
                PlanNode {
                    op: Operator::ScanParquet(ScanParquet {
                        files: vec![ScanFile::new(sample_file_meta())],
                        file_constant_columns: vec![],
                        schema: schema.clone(),
                    }),
                    inputs: vec![],
                },
                PlanNode {
                    op: Operator::Filter(Filter {
                        predicate: Arc::new(Predicate::from_expr(expr!(col("id") > 5i32))),
                    }),
                    inputs: vec![0],
                },
            ],
        };

        let Some(proto_op::operation::Op::QueryPlan(plan)) = decode(&Operation::QueryPlan(plan)).op
        else {
            panic!("expected a QueryPlan");
        };
        assert_eq!(plan.nodes.len(), 2);

        // Source node: ScanParquet at index 0, no inputs.
        let source = &plan.nodes[0];
        assert!(source.inputs.is_empty());
        let Some(proto_plan::operator::Op::ScanParquet(scan)) = &source.op.as_ref().unwrap().op
        else {
            panic!("expected ScanParquet");
        };
        assert_eq!(scan.files.len(), 1);
        assert_eq!(scan.schema.as_ref().unwrap().fields.len(), 2);

        // Filter node at index 1: consumes node 0, carries a `id > 5` binary predicate.
        let filter_node = &plan.nodes[1];
        assert_eq!(filter_node.inputs.len(), 1);
        assert_eq!(filter_node.inputs[0], 0);
        let Some(proto_plan::operator::Op::Filter(filter)) = &filter_node.op.as_ref().unwrap().op
        else {
            panic!("expected Filter");
        };
        let predicate = filter.predicate.as_ref().unwrap();
        let Some(proto_expr::predicate::Kind::Binary(binary)) = &predicate.kind else {
            panic!("expected a binary predicate");
        };
        assert_eq!(binary.op, proto_expr::BinaryPredicateOp::GreaterThan as i32);
        assert!(matches!(
            binary.left.as_ref().unwrap().kind,
            Some(proto_expr::expression::Kind::Column(_))
        ));
    }

    #[rstest]
    #[case(
        Operator::ScanParquet(ScanParquet {
            files: vec![],
            file_constant_columns: vec![],
            schema: sample_schema(),
        }),
        "scan_parquet"
    )]
    #[case(
        Operator::ScanJson(ScanJson {
            files: vec![],
            file_constant_columns: vec![],
            schema: sample_schema(),
        }),
        "scan_json"
    )]
    #[case(Operator::Values(Values { schema: sample_schema(), rows: vec![] }), "values")]
    #[case(
        Operator::RelationSource(RelationRef::new("relation-7", sample_schema())),
        "relation_source"
    )]
    #[case(
        Operator::Project(Project {
            expr: Arc::new(Expression::struct_from([lit(1)])),
            schema: sample_schema(),
        }),
        "project"
    )]
    #[case(Operator::Filter(Filter { predicate: Arc::new(Predicate::TRUE) }), "filter")]
    #[case(
        Operator::DynamicScan(DynamicScan {
            schema: sample_schema(),
            file_type: FileType::Parquet,
            base_url: Url::parse("memory:///").unwrap(),
            file_constant_columns: vec![],
            path_column: column_name!("path"),
            file_size_column: column_name!("size"),
            last_modified_column: column_name!("filemod"),
            dv_column: Some(column_name!("dv")),
        }),
        "dynamic_scan"
    )]
    #[case(
        Operator::Aggregate(Aggregate {
            group_by: vec![],
            aggs: vec![],
            schema: sample_schema(),
        }),
        "aggregate"
    )]
    #[case(
        Operator::SemiJoin(SemiJoin { inverted: false, keys: vec![] }),
        "semi_join"
    )]
    #[case(
        Operator::PrefixSum(PrefixSum {
            input: ColumnName::new(["n"]),
            output: "offset".to_string(),
            start: 0,
            schema: sample_schema(),
        }),
        "prefix_sum"
    )]
    #[case(Operator::UnionAll(UnionAll), "union_all")]
    #[case(Operator::WriteJson(WriteJson {
        file_path: Url::parse("memory:///out.json").unwrap(), overwrite: false,
        schema: sample_schema(), ordered: true,
    }), "write_json")]
    #[case(Operator::WriteParquet(WriteParquet::new(
        sample_schema(), Url::parse("memory:///out.parquet").unwrap(),
    )), "write_parquet")]
    #[case(Operator::WriteParquetFiles(WriteParquetFiles::new(
        sample_schema(), Url::parse("memory:///files/").unwrap(),
        FileNamer::uuid("part-", ".parquet"),
    )), "write_parquet_files")]
    fn from_operator(#[case] op: Operator, #[case] expected: &str) {
        use proto_plan::operator::Op;
        let kind = match proto_plan::Operator::from(&op).op.unwrap() {
            Op::ScanParquet(_) => "scan_parquet",
            Op::ScanJson(_) => "scan_json",
            Op::Values(_) => "values",
            Op::RelationSource(_) => "relation_source",
            Op::Project(_) => "project",
            Op::Filter(_) => "filter",
            Op::DynamicScan(_) => "dynamic_scan",
            Op::Aggregate(_) => "aggregate",
            Op::SemiJoin(_) => "semi_join",
            Op::PrefixSum(_) => "prefix_sum",
            Op::UnionAll(_) => "union_all",
            Op::WriteJson(_) => "write_json",
            Op::WriteParquet(_) => "write_parquet",
            Op::WriteParquetFiles(node) => {
                assert_eq!(node.write_schema, Some(sample_schema().as_ref().into()));
                assert_eq!(node.base_url, "memory:///files/");
                assert!(!node.file_namer.is_empty());
                "write_parquet_files"
            }
        };
        assert_eq!(kind, expected);
    }

    #[rstest]
    fn write_parquet_files_wire_preserves_empty_output_option(
        #[values(None, Some(false), Some(true))] emit_empty_file: Option<bool>,
    ) -> KernelResult<()> {
        // GIVEN: a multi-file write with the default or an explicit empty-output policy.
        let defaults = WriteParquetFiles::new(
            sample_schema(),
            Url::parse("memory:///files/")?,
            FileNamer::uuid("part-", ".parquet"),
        );
        let mut write = defaults.clone();
        if let Some(emit_empty_file) = emit_empty_file {
            write = write.with_emit_empty_file(emit_empty_file);
        }
        let input = PlanBuilder::scan_parquet([sample_file_meta()], &[], sample_schema())?;
        let plan = PlanBuilder::write_parquet_files([input], write)?.build()?;

        // WHEN: the operation is encoded and decoded through the public wire API.
        let Some(proto_op::operation::Op::QueryPlan(plan)) = decode(&Operation::QueryPlan(plan)).op
        else {
            panic!("expected QueryPlan");
        };
        let Some(proto_plan::operator::Op::WriteParquetFiles(write)) =
            &plan.nodes.last().unwrap().op.as_ref().unwrap().op
        else {
            panic!("expected WriteParquetFiles");
        };

        // THEN: the empty-output flag and opaque naming bytes have their declared wire fields.
        let naming = defaults.file_namer.to_bytes();
        assert_eq!(write.file_namer, naming);
        let restored = FileNamer::from_bytes(&write.file_namer)?;
        let name = restored.next_path(&std::collections::HashMap::new())?;
        assert!(name.starts_with("part-"));
        assert!(name.ends_with(".parquet"));
        let mut expected = b"\x0a\x0e\x0a\x0c\x0a\x02id\x12\x04\x0a\x02\x08\x03\x18\x01\
            \x12\x10memory:///files/"
            .to_vec();
        if emit_empty_file == Some(true) {
            expected.extend([0x20, 0x01]);
        }
        expected.push(0x3a);
        prost::encoding::encode_varint(naming.len() as u64, &mut expected);
        expected.extend(naming);
        assert_eq!(prost::Message::encode_to_vec(write), expected);
        Ok(())
    }

    #[rstest]
    fn parquet_writes_wire_preserves_physical_options(
        #[values(false, true)] multiple_files: bool,
        #[values(
            (None, 0u8),
            (Some(ParquetCompressionCodec::Uncompressed), 1),
            (Some(ParquetCompressionCodec::Snappy), 2),
            (Some(ParquetCompressionCodec::Gzip), 3),
            (Some(ParquetCompressionCodec::Lz4), 4),
            (Some(ParquetCompressionCodec::Lz4Raw), 5),
            (Some(ParquetCompressionCodec::Zstd), 6),
        )]
        codec: (Option<ParquetCompressionCodec>, u8),
        #[values(
            (None, 0u8),
            (Some(ParquetDataPageFormat::DataPageV1), 1),
            (Some(ParquetDataPageFormat::DataPageV2), 2),
        )]
        format: (Option<ParquetDataPageFormat>, u8),
    ) -> KernelResult<()> {
        // GIVEN: generic writes carrying physical options alongside existing write settings.
        let naming = FileNamer::uuid("part-", ".parquet").to_bytes();
        let schema = sample_schema();
        let input = PlanBuilder::scan_parquet([sample_file_meta()], &[], schema.clone())?;
        let plan = if multiple_files {
            let mut write = WriteParquetFiles::new(
                schema.clone(),
                Url::parse("memory:///files/")?,
                FileNamer::uuid("part-", ".parquet"),
            )
            .with_emit_empty_file(true);
            if let Some(codec) = codec.0 {
                write = write.with_compression_codec(codec);
            }
            if let Some(format) = format.0 {
                write = write.with_data_page_format(format);
            }
            PlanBuilder::write_parquet_files([input], write)?
        } else {
            let mut write = WriteParquet::new(schema.clone(), Url::parse("memory:///out.parquet")?)
                .with_stats_agg([StatsAgg::new("row_count", Agg::CountStar)])
                .with_overwrite(true)
                .with_ordered(true);
            if let Some(codec) = codec.0 {
                write = write.with_compression_codec(codec);
            }
            if let Some(format) = format.0 {
                write = write.with_data_page_format(format);
            }
            PlanBuilder::write_parquet([input], write)?
        }
        .build()?;

        // WHEN: the public wire API serializes the plan and a consumer decodes it.
        let Some(proto_op::operation::Op::QueryPlan(plan)) = decode(&Operation::QueryPlan(plan)).op
        else {
            panic!("expected QueryPlan");
        };
        let op = plan
            .nodes
            .last()
            .unwrap()
            .op
            .as_ref()
            .unwrap()
            .op
            .as_ref()
            .unwrap();

        // THEN: the fixed existing payload survives and optional fields retain explicit presence.
        let (actual, legacy_bytes, codec_tag, format_tag) = match op {
            proto_plan::operator::Op::WriteParquetFiles(write) => {
                assert!(write.emit_empty_file);
                assert_eq!(write.write_schema, Some(schema.as_ref().into()));
                let legacy = b"\x0a\x0e\x0a\x0c\x0a\x02id\x12\x04\x0a\x02\x08\x03\x18\x01\
                    \x12\x10memory:///files/\x20\x01";
                (
                    prost::Message::encode_to_vec(write),
                    legacy.as_slice(),
                    0x28,
                    0x30,
                )
            }
            proto_plan::operator::Op::WriteParquet(write) => {
                assert!(write.overwrite && write.ordered);
                assert_eq!(write.write_schema, Some(schema.as_ref().into()));
                assert_eq!(write.stats_agg.len(), 1);
                assert_eq!(write.stats_agg[0].name, "row_count");
                let legacy = b"\x0a\x15memory:///out.parquet\
                    \x12\x0e\x0a\x0c\x0a\x02id\x12\x04\x0a\x02\x08\x03\x18\x01\
                    \x18\x01\x20\x01\x2a\x0f\x0a\x09row_count\x12\x02\x3a\x00\
                    \x32\x4a\x0a\x10\x0a\x08location\x12\x04\x0a\x02\x08\x01\
                    \x0a\x0c\x0a\x04size\x12\x04\x0a\x02\x08\x02\
                    \x0a\x15\x0a\x0dlast_modified\x12\x04\x0a\x02\x08\x02\
                    \x0a\x11\x0a\x09row_count\x12\x04\x0a\x02\x08\x02";
                (
                    prost::Message::encode_to_vec(write),
                    legacy.as_slice(),
                    0x38,
                    0x40,
                )
            }
            _ => panic!("expected Parquet write"),
        };
        let mut expected = legacy_bytes.to_vec();
        if codec.0.is_some() {
            expected.extend([codec_tag, codec.1]);
        }
        if format.0.is_some() {
            expected.extend([format_tag, format.1]);
        }
        if multiple_files {
            expected.push(0x3a);
            prost::encoding::encode_varint(naming.len() as u64, &mut expected);
            expected.extend(naming);
        }
        assert_eq!(actual, expected);
        Ok(())
    }

    #[rstest]
    #[case::json(FileType::Json, false)]
    #[case::parquet(FileType::Parquet, false)]
    #[case::parquet_stats(FileType::Parquet, true)]
    fn from_write(
        #[case] file_type: FileType,
        #[case] with_stats: bool,
        #[values(false, true)] overwrite: bool,
        #[values(false, true)] ordered: bool,
    ) -> KernelResult<()> {
        let node = WriteJson {
            file_path: Url::parse("memory:///output%20file")?,
            overwrite,
            ordered,
            schema: sample_schema(),
        };
        let (path, actual_overwrite, actual_ordered, schema) = match file_type {
            FileType::Json => {
                let proto = proto_plan::WriteJsonNode::from(&node);
                (
                    proto.file_path,
                    proto.overwrite,
                    proto.ordered,
                    proto.schema,
                )
            }
            FileType::Parquet => {
                let stats_agg = if with_stats {
                    vec![StatsAgg::new("row_count", Agg::CountStar)]
                } else {
                    vec![]
                };
                let input =
                    PlanBuilder::scan_parquet([sample_file_meta()], &[], node.schema.clone())?;
                let plan = PlanBuilder::write_parquet(
                    [input],
                    WriteParquet::new(node.schema.clone(), node.file_path.clone())
                        .with_stats_agg(stats_agg)
                        .with_overwrite(overwrite)
                        .with_ordered(ordered),
                )?
                .build()?;
                let Operator::WriteParquet(write) = &plan.nodes.last().unwrap().op else {
                    panic!("expected WriteParquet");
                };
                let expected = if with_stats {
                    FILE_META_SCHEMA.add([StructField::not_null("row_count", DataType::LONG)])?
                } else {
                    FILE_META_SCHEMA.as_ref().clone()
                };
                assert_eq!(write.output_schema.as_ref(), &expected);
                assert_eq!(write.output_schema, plan.schema);
                let proto = proto_plan::WriteParquetNode::from(write);
                assert_eq!(proto.output_schema, Some((&expected).into()));
                let expected_stats = if with_stats {
                    vec![proto_plan::write_parquet_node::StatsAgg {
                        name: "row_count".into(),
                        agg: Some((&Agg::CountStar).into()),
                    }]
                } else {
                    vec![]
                };
                assert_eq!(proto.stats_agg, expected_stats);
                (
                    proto.file_path,
                    proto.overwrite,
                    proto.ordered,
                    proto.write_schema,
                )
            }
        };
        assert_eq!(path, node.file_path.as_str());
        assert_eq!(actual_overwrite, overwrite);
        assert_eq!(actual_ordered, ordered);
        assert_eq!(schema, Some(node.schema.as_ref().into()));
        Ok(())
    }

    #[test]
    fn from_scan_file() {
        let scan_file = ScanFile {
            meta: sample_file_meta(),
            file_constants: vec![Scalar::Integer(1), Scalar::String("x".into())],
        };
        let proto = proto_plan::ScanFile::from(&scan_file);
        assert!(proto.meta.is_some());
        assert_eq!(proto.file_constants.len(), 2);
    }

    #[test]
    fn from_scan_parquet() {
        let node = ScanParquet {
            files: vec![ScanFile::new(sample_file_meta())],
            file_constant_columns: vec!["c".to_string()],
            schema: sample_schema(),
        };
        let proto = proto_plan::ScanParquetNode::from(&node);
        assert_eq!(proto.files.len(), 1);
        assert_eq!(proto.file_constant_columns.len(), 1);
        assert!(proto.schema.is_some());
    }

    #[test]
    fn from_scan_json() {
        let node = ScanJson {
            files: vec![ScanFile::new(sample_file_meta())],
            file_constant_columns: vec!["c".to_string()],
            schema: sample_schema(),
        };
        let proto = proto_plan::ScanJsonNode::from(&node);
        assert_eq!(proto.files.len(), 1);
        assert_eq!(proto.file_constant_columns.len(), 1);
        assert!(proto.schema.is_some());
    }

    #[test]
    fn from_values() {
        let node = Values {
            schema: sample_schema(),
            rows: vec![vec![Scalar::Integer(1)], vec![Scalar::Integer(2)]],
        };
        let proto = proto_plan::ValuesNode::from(&node);
        assert!(proto.schema.is_some());
        assert_eq!(proto.rows.len(), 2);
        assert_eq!(proto.rows[0].values.len(), 1);
    }

    #[test]
    fn from_relation_source() {
        let node = RelationRef::new("scope/a:relation", sample_schema());
        let proto = proto_plan::RelationSourceNode::from(&node);
        assert_eq!(proto.id, "scope/a:relation");
        assert!(proto.schema.is_some());
    }

    #[test]
    fn from_project() {
        let node = Project {
            expr: Arc::new(Expression::struct_from([lit(1)])),
            schema: sample_schema(),
        };
        let proto = proto_plan::ProjectNode::from(&node);
        assert!(proto.expr.is_some());
        assert!(proto.schema.is_some());
    }

    #[test]
    fn from_filter() {
        let node = Filter {
            predicate: Arc::new(Predicate::TRUE),
        };
        let proto = proto_plan::FilterNode::from(&node);
        assert!(proto.predicate.is_some());
    }

    fn sample_dynamic_scan_input_schema() -> SchemaRef {
        schema_ref! {
            not_null "path": STRING,
            not_null "size": LONG,
            not_null "filemod": LONG,
            nullable "dv": (DeletionVectorDescriptor::to_schema()),
            nullable "c": INTEGER,
        }
    }

    fn sample_dynamic_scan_output_schema() -> SchemaRef {
        schema_ref! {
            nullable "id": INTEGER,
            nullable "c": INTEGER,
        }
    }

    #[rstest]
    #[case(
        FileType::Json,
        Url::parse("memory:///base/").unwrap(),
        "memory:///base/",
        Some(column_name!("dv"))
    )]
    #[case(
        FileType::Parquet,
        Url::parse("file:///table/").unwrap(),
        "file:///table/",
        Some(column_name!("dv"))
    )]
    #[case(
        FileType::Parquet,
        Url::parse("memory:///base/").unwrap(),
        "memory:///base/",
        None
    )]
    fn from_dynamic_scan(
        #[case] file_type: FileType,
        #[case] base_url: Url,
        #[case] expected_base_url: &str,
        #[case] dv_column: Option<ColumnName>,
    ) -> KernelResult<()> {
        let expect_dv_column = dv_column.is_some();
        let node = DynamicScan::try_new(
            &sample_dynamic_scan_input_schema(),
            sample_dynamic_scan_output_schema(),
            file_type,
            base_url,
            ["c"],
            column_name!("path"),
            column_name!("size"),
            column_name!("filemod"),
            dv_column,
        )?;
        let proto = proto_plan::DynamicScanNode::from(&node);
        assert!(proto.schema.is_some());
        assert_eq!(
            proto.file_type,
            proto_plan::FileType::from(file_type) as i32
        );
        assert_eq!(proto.base_url, expected_base_url);
        assert_eq!(proto.file_constant_columns.len(), 1);
        assert_eq!(proto.dv_column.is_some(), expect_dv_column);

        assert_eq!(
            proto.path_column.expect("path column present").path,
            ["path"]
        );
        assert_eq!(
            proto
                .file_size_column
                .expect("file size column present")
                .path,
            ["size"]
        );
        assert_eq!(
            proto
                .last_modified_column
                .expect("last modified column present")
                .path,
            ["filemod"]
        );
        Ok(())
    }

    #[test]
    fn from_aggregate() {
        let node = Aggregate {
            group_by: vec![column_name!("g")],
            aggs: vec![Agg::max(column_name!("a"))],
            schema: sample_schema(),
        };
        let proto = proto_plan::AggregateNode::from(&node);
        assert_eq!(proto.group_by.len(), 1);
        assert_eq!(proto.aggs.len(), 1);
        assert!(proto.aggs[0].func.is_some());
        assert!(proto.schema.is_some());
    }

    #[test]
    fn from_prefix_sum() {
        let node = PrefixSum {
            input: ColumnName::new(["n"]),
            output: "offset".to_string(),
            start: 42,
            schema: sample_schema(),
        };
        let proto = proto_plan::PrefixSumNode::from(&node);
        assert_eq!(proto.input.expect("input").path, ["n"]);
        assert_eq!(proto.output, "offset");
        assert_eq!(proto.start, 42);
        assert!(proto.schema.is_some());
    }

    #[rstest]
    #[case(Agg::min(column_name!("a")), "min")]
    #[case(Agg::max(column_name!("a")), "max")]
    #[case(Agg::sum(column_name!("a")), "sum")]
    #[case(Agg::count(column_name!("a")), "count")]
    #[case(Agg::count_star(), "count_star")]
    #[case(Agg::first_non_null(column_name!("a")), "first_non_null")]
    #[case(Agg::min_non_null_by(column_name!("a"), column_name!("s"), column_name!("k")), "min_non_null_by")]
    #[case(Agg::max_non_null_by(column_name!("a"), column_name!("s"), column_name!("k")), "max_non_null_by")]
    fn from_agg(#[case] agg: Agg, #[case] expected: &str) {
        use proto_plan::agg::Func;
        let proto = proto_plan::Agg::from(&agg);
        let kind = match proto.func.unwrap() {
            Func::Min(_) => "min",
            Func::Max(_) => "max",
            Func::Sum(_) => "sum",
            Func::Count(_) => "count",
            Func::CountStar(_) => "count_star",
            Func::FirstNonNull(agg) => {
                assert_eq!(agg.value.unwrap().path, ["a"]);
                "first_non_null"
            }
            Func::MinNonNullBy(_) => "min_non_null_by",
            Func::MaxNonNullBy(_) => "max_non_null_by",
        };
        assert_eq!(kind, expected);
    }

    #[rstest]
    #[case(true)]
    #[case(false)]
    fn from_semi_join(#[case] inverted: bool) -> KernelResult<()> {
        let (probe, build) = (column_name!("p"), column_name!("b"));
        let key = JoinKey::try_new(
            probe.clone(),
            build.clone(),
            &schema! { nullable "p": LONG },
            &schema! { nullable "b": LONG },
        )?;
        let node = SemiJoin {
            inverted,
            keys: vec![key],
        };
        let proto = proto_plan::SemiJoinNode::from(&node);
        assert_eq!(proto.inverted, inverted);
        let expected = proto_plan::JoinKey {
            probe: Some((&probe).into()),
            build: Some((&build).into()),
            key_type: Some(proto_join_key_primitive(JoinKeyPrimitive::Long)),
        };
        assert_eq!(proto.keys, [expected]);
        Ok(())
    }

    fn proto_join_key_primitive(primitive: JoinKeyPrimitive) -> proto_plan::JoinKeyType {
        proto_plan::JoinKeyType {
            kind: Some(JoinKeyTypeKind::Primitive(primitive as i32)),
        }
    }

    #[rstest]
    #[case(JoinKeyType::Boolean, JoinKeyPrimitive::Boolean)]
    #[case(JoinKeyType::Byte, JoinKeyPrimitive::Byte)]
    #[case(JoinKeyType::Short, JoinKeyPrimitive::Short)]
    #[case(JoinKeyType::Integer, JoinKeyPrimitive::Integer)]
    #[case(JoinKeyType::Long, JoinKeyPrimitive::Long)]
    #[case(JoinKeyType::String, JoinKeyPrimitive::String)]
    fn from_join_key_primitive_type(
        #[case] key_type: JoinKeyType,
        #[case] expected: JoinKeyPrimitive,
    ) {
        let proto = proto_plan::JoinKeyType::from(&key_type);
        assert_eq!(proto, proto_join_key_primitive(expected));
    }

    #[test]
    fn from_join_key_struct_type_keeps_field_names_order_and_nesting() {
        let field = |name: &str, key_type| JoinKeyField {
            name: name.to_string(),
            key_type,
        };
        let dv = JoinKeyType::Struct(vec![field("offset", JoinKeyType::Integer)]);
        let key_type =
            JoinKeyType::Struct(vec![field("path", JoinKeyType::String), field("dv", dv)]);

        let proto_field = |name: &str, key_type| proto_plan::JoinKeyField {
            name: name.to_string(),
            key_type: Some(key_type),
        };
        let proto_struct = |fields| proto_plan::JoinKeyType {
            kind: Some(JoinKeyTypeKind::Struct(proto_plan::JoinKeyStructType {
                fields,
            })),
        };
        let offset = proto_field(
            "offset",
            proto_join_key_primitive(JoinKeyPrimitive::Integer),
        );
        let expected = proto_struct(vec![
            proto_field("path", proto_join_key_primitive(JoinKeyPrimitive::String)),
            proto_field("dv", proto_struct(vec![offset])),
        ]);
        assert_eq!(proto_plan::JoinKeyType::from(&key_type), expected);
    }

    #[rstest]
    #[case(FileType::Parquet, proto_plan::FileType::Parquet)]
    #[case(FileType::Json, proto_plan::FileType::Json)]
    fn from_file_type(#[case] value: FileType, #[case] expected: proto_plan::FileType) {
        assert_eq!(proto_plan::FileType::from(value) as i32, expected as i32);
    }

    // === Expressions ===

    #[rstest]
    #[case(lit(1), "literal")]
    #[case(col!("a"), "column")]
    #[case(Expression::Predicate(Box::new(Predicate::TRUE)), "predicate")]
    #[case(Expression::struct_from([lit(1)]), "struct_expr")]
    #[case(
        Expression::StructPatch(
            ExpressionStructPatchBuilder::new().append(lit(1)).build().unwrap(),
        ),
        "transform"
    )]
    #[case(Expression::unary(UnaryExpressionOp::TO_JSON, lit(1)), "unary")]
    #[case(Expression::binary(BinaryExpressionOp::Plus, lit(1), lit(2)), "binary")]
    #[case(expr!(coalesce(1, 2)), "variadic")]
    #[case(Expression::opaque(TestOpaqueExprOp, [lit(1)]), "opaque")]
    #[case(Expression::parse_json(lit("{}"), sample_schema()), "parse_json")]
    #[case(
        Expression::map_to_struct(col!("m"), MapToStructOptions::default()),
        "map_to_struct"
    )]
    #[case(
        Expression::map_to_struct(
            col!("m"),
            MapToStructOptions::default().with_timestamp_timezone("+01:00")
        ),
        "map_to_struct"
    )]
    #[case(Expression::unknown("x"), "unknown")]
    #[case(Expression::case_when([(Predicate::TRUE, lit(1))], lit(2)), "case_when")]
    fn from_expression(#[case] expr: Expression, #[case] expected: &str) {
        use proto_expr::expression::Kind;
        let kind = match proto_expr::Expression::from(&expr).kind.unwrap() {
            Kind::Literal(_) => "literal",
            Kind::Column(_) => "column",
            Kind::Predicate(_) => "predicate",
            Kind::StructExpr(_) => "struct_expr",
            Kind::Transform(_) => "transform",
            Kind::Unary(_) => "unary",
            Kind::Binary(_) => "binary",
            Kind::Variadic(_) => "variadic",
            Kind::CaseWhen(_) => "case_when",
            Kind::Opaque(_) => "opaque",
            Kind::ParseJson(_) => "parse_json",
            Kind::MapToStruct(_) => "map_to_struct",
            Kind::Unknown(_) => "unknown",
        };
        assert_eq!(kind, expected);
    }

    #[rstest]
    #[case::safe(Expression::cast(col!("n"), DataType::INTEGER), "cast_to_integer")]
    #[case::strict(
        Expression::cast_strict(col!("n"), DataType::INTEGER),
        "strict_cast_to_integer"
    )]
    fn from_cast_expression_keeps_mode_in_unknown_name(
        #[case] expr: Expression,
        #[case] expected: &str,
    ) {
        assert_eq!(
            proto_expr::Expression::from(&expr).kind,
            Some(ExprKind::Unknown(expected.to_string()))
        );
    }

    #[rstest]
    #[case(Predicate::TRUE, "boolean_expression")]
    #[case(Predicate::from_expr(expr!(not(true))), "not")]
    #[case(Predicate::from_expr(expr!(is_null(1))), "unary")]
    #[case(Predicate::from_expr(expr!(1 > 2)), "binary")]
    #[case(Predicate::from_expr(expr!(and(true, false))), "junction")]
    #[case(Predicate::opaque(TestOpaquePredOp, [lit(1)]), "opaque")]
    #[case(Predicate::Unknown("x".to_string()), "unknown")]
    fn from_predicate(#[case] pred: Predicate, #[case] expected: &str) {
        use proto_expr::predicate::Kind;
        let kind = match proto_expr::Predicate::from(&pred).kind.unwrap() {
            Kind::BooleanExpression(_) => "boolean_expression",
            Kind::Not(_) => "not",
            Kind::Unary(_) => "unary",
            Kind::Binary(_) => "binary",
            Kind::Junction(_) => "junction",
            Kind::Opaque(_) => "opaque",
            Kind::Unknown(_) => "unknown",
        };
        assert_eq!(kind, expected);
    }

    #[test]
    fn from_mumbling_bitmap_contains_lowers_to_unknown() {
        let pred =
            Predicate::try_mumbling_bitmap_contains(encode_positions(&[1]), col!("value")).unwrap();
        assert_eq!(
            proto_expr::Predicate::from(&pred).kind,
            Some(PredKind::Unknown("mumbling_bitmap_contains".to_string()))
        );
    }

    #[test]
    fn from_column_name() {
        let proto = proto_expr::ColumnName::from(&column_name!("a.b.c"));
        assert_eq!(proto.path, vec!["a", "b", "c"]);
    }

    #[test]
    fn from_struct_expression() {
        let proto_expr::expression::Kind::StructExpr(plain) =
            expr_kind_of(Expression::struct_from([lit(1), lit(2)]))
        else {
            panic!("expected a struct expression");
        };
        assert_eq!(plain.exprs.len(), 2);
        assert!(plain.nullability_predicate.is_none());

        let proto_expr::expression::Kind::StructExpr(guarded) = expr_kind_of(
            Expression::struct_with_nullability_from([lit(1)], lit(true)),
        ) else {
            panic!("expected a struct expression");
        };
        assert_eq!(guarded.exprs.len(), 1);
        assert!(guarded.nullability_predicate.is_some());
    }

    #[rstest]
    #[case::to_json_millis(
        UnaryExpressionOp::TO_JSON,
        proto_expr::UnaryExpressionOp::ToJson,
        false
    )]
    #[case::to_json_micros(
        UnaryExpressionOp::ToJson { full_precision_timestamps: true },
        proto_expr::UnaryExpressionOp::ToJson,
        true
    )]
    #[case::map_len(
        UnaryExpressionOp::MapLen,
        proto_expr::UnaryExpressionOp::MapLen,
        false
    )]
    fn from_unary_expression(
        #[case] op: UnaryExpressionOp,
        #[case] expected_op: proto_expr::UnaryExpressionOp,
        #[case] expected_full_precision_timestamps: bool,
    ) {
        let proto_expr::expression::Kind::Unary(unary) =
            expr_kind_of(Expression::unary(op, lit(1)))
        else {
            panic!("expected a unary expression");
        };
        assert_eq!(unary.op, expected_op as i32);
        assert_eq!(
            unary.to_json_full_precision_timestamps,
            expected_full_precision_timestamps
        );
        assert!(unary.expr.is_some());
    }

    #[test]
    fn from_binary_expression() {
        let proto_expr::expression::Kind::Binary(binary) =
            expr_kind_of(Expression::binary(BinaryExpressionOp::Plus, lit(1), lit(2)))
        else {
            panic!("expected a binary expression");
        };
        assert_eq!(binary.op, proto_expr::BinaryExpressionOp::Plus as i32);
        assert!(binary.left.is_some());
        assert!(binary.right.is_some());
    }

    #[test]
    fn from_variadic_expression() {
        let proto_expr::expression::Kind::Variadic(variadic) =
            expr_kind_of(expr!(coalesce(1, 2, 3)))
        else {
            panic!("expected a variadic expression");
        };
        assert_eq!(
            variadic.op,
            proto_expr::VariadicExpressionOp::Coalesce as i32
        );
        assert_eq!(variadic.exprs.len(), 3);
    }

    #[test]
    fn from_opaque_expression() {
        let proto_expr::expression::Kind::Opaque(opaque) =
            expr_kind_of(Expression::opaque(TestOpaqueExprOp, [lit(1), lit(2)]))
        else {
            panic!("expected an opaque expression");
        };
        assert_eq!(opaque.name, "test_opaque_expr");
        assert_eq!(opaque.exprs.len(), 2);
    }

    #[test]
    fn from_parse_json_expression() {
        let proto_expr::expression::Kind::ParseJson(parse_json) =
            expr_kind_of(Expression::parse_json(lit("{}"), sample_schema()))
        else {
            panic!("expected a parse_json expression");
        };
        assert!(parse_json.json_expr.is_some());
        assert!(parse_json.output_schema.is_some());
    }

    #[test]
    fn from_map_to_struct_expression() {
        let proto_expr::expression::Kind::MapToStruct(map_to_struct) = expr_kind_of(
            Expression::map_to_struct(col!("m"), MapToStructOptions::default()),
        ) else {
            panic!("expected a map_to_struct expression");
        };
        assert!(map_to_struct.map_expr.is_some());
        assert_eq!(map_to_struct.options, None);

        let proto_expr::expression::Kind::MapToStruct(map_to_struct) =
            expr_kind_of(Expression::map_to_struct(
                col!("m"),
                MapToStructOptions::default().with_timestamp_timezone("America/Los_Angeles"),
            ))
        else {
            panic!("expected a map_to_struct expression");
        };
        assert_eq!(
            map_to_struct
                .options
                .as_ref()
                .and_then(|options| options.timestamp_timezone.as_deref()),
            Some("America/Los_Angeles")
        );
    }

    #[test]
    fn from_unary_predicate() {
        let proto_expr::predicate::Kind::Unary(unary) =
            pred_kind_of(Predicate::from_expr(expr!(is_null(1))))
        else {
            panic!("expected a unary predicate");
        };
        assert_eq!(unary.op, proto_expr::UnaryPredicateOp::IsNull as i32);
        assert!(unary.expr.is_some());
    }

    #[test]
    fn from_binary_predicate() {
        let proto_expr::predicate::Kind::Binary(binary) =
            pred_kind_of(Predicate::from_expr(expr!(1 > 2)))
        else {
            panic!("expected a binary predicate");
        };
        assert_eq!(binary.op, proto_expr::BinaryPredicateOp::GreaterThan as i32);
        assert!(binary.left.is_some());
        assert!(binary.right.is_some());
    }

    #[test]
    fn from_junction_predicate() {
        let proto_expr::predicate::Kind::Junction(junction) =
            pred_kind_of(Predicate::from_expr(expr!(and(true, false))))
        else {
            panic!("expected a junction predicate");
        };
        assert_eq!(junction.op, proto_expr::JunctionPredicateOp::And as i32);
        assert_eq!(junction.preds.len(), 2);
    }

    #[test]
    fn from_opaque_predicate() {
        let proto_expr::predicate::Kind::Opaque(opaque) =
            pred_kind_of(Predicate::opaque(TestOpaquePredOp, [lit(1), lit(2)]))
        else {
            panic!("expected an opaque predicate");
        };
        assert_eq!(opaque.name, "test_opaque_pred");
        assert_eq!(opaque.exprs.len(), 2);
    }

    #[test]
    fn from_struct_patch() {
        let patch = ExpressionStructPatchBuilder::new()
            .replace("a", lit(1))
            .insert_after("b", lit(2))
            .drop_if_exists("c")
            .prepend(lit(0))
            .append(lit(3))
            .build()
            .unwrap();

        let transform = proto_expr::Transform::from(&patch);

        // `replace` drops the input field, so `is_replace` is true and it is not optional.
        assert!(transform.field_transforms["a"].is_replace);
        assert!(!transform.field_transforms["a"].optional);
        // `insert_after` keeps the input field, so `is_replace` is false.
        assert!(!transform.field_transforms["b"].is_replace);
        // `drop_if_exists` drops the input field optionally.
        assert!(transform.field_transforms["c"].is_replace);
        assert!(transform.field_transforms["c"].optional);
        // A top-level transform carries no input path.
        assert!(transform.input_path.is_none());
        assert_eq!(transform.prepended_fields.len(), 1);
        assert_eq!(transform.appended_fields.len(), 1);
    }

    // === Expression and predicate operators ===

    #[rstest]
    #[case(UnaryExpressionOp::TO_JSON, proto_expr::UnaryExpressionOp::ToJson)]
    #[case(
        UnaryExpressionOp::UriEncodeFileLocation,
        proto_expr::UnaryExpressionOp::UriEncodeFileLocation
    )]
    #[case(UnaryExpressionOp::MapLen, proto_expr::UnaryExpressionOp::MapLen)]
    fn from_unary_expression_op(
        #[case] op: UnaryExpressionOp,
        #[case] expected: proto_expr::UnaryExpressionOp,
    ) {
        assert_eq!(
            proto_expr::UnaryExpressionOp::from(op) as i32,
            expected as i32
        );
    }

    #[rstest]
    #[case(BinaryExpressionOp::Plus, proto_expr::BinaryExpressionOp::Plus)]
    #[case(BinaryExpressionOp::Minus, proto_expr::BinaryExpressionOp::Minus)]
    #[case(BinaryExpressionOp::Multiply, proto_expr::BinaryExpressionOp::Multiply)]
    #[case(BinaryExpressionOp::Divide, proto_expr::BinaryExpressionOp::Divide)]
    fn from_binary_expression_op(
        #[case] op: BinaryExpressionOp,
        #[case] expected: proto_expr::BinaryExpressionOp,
    ) {
        assert_eq!(
            proto_expr::BinaryExpressionOp::from(op) as i32,
            expected as i32
        );
    }

    #[rstest]
    #[case(
        VariadicExpressionOp::Coalesce,
        proto_expr::VariadicExpressionOp::Coalesce
    )]
    #[case(VariadicExpressionOp::Array, proto_expr::VariadicExpressionOp::Array)]
    fn from_variadic_expression_op(
        #[case] op: VariadicExpressionOp,
        #[case] expected: proto_expr::VariadicExpressionOp,
    ) {
        assert_eq!(
            proto_expr::VariadicExpressionOp::from(op) as i32,
            expected as i32
        );
    }

    #[rstest]
    #[case(UnaryPredicateOp::IsNull, proto_expr::UnaryPredicateOp::IsNull)]
    #[case(
        UnaryPredicateOp::HasUriScheme,
        proto_expr::UnaryPredicateOp::HasUriScheme
    )]
    fn from_unary_predicate_op(
        #[case] op: UnaryPredicateOp,
        #[case] expected: proto_expr::UnaryPredicateOp,
    ) {
        assert_eq!(
            proto_expr::UnaryPredicateOp::from(op) as i32,
            expected as i32
        );
    }

    #[rstest]
    #[case(BinaryPredicateOp::LessThan, proto_expr::BinaryPredicateOp::LessThan)]
    #[case(
        BinaryPredicateOp::GreaterThan,
        proto_expr::BinaryPredicateOp::GreaterThan
    )]
    #[case(BinaryPredicateOp::Equal, proto_expr::BinaryPredicateOp::Equal)]
    #[case(BinaryPredicateOp::Distinct, proto_expr::BinaryPredicateOp::Distinct)]
    #[case(BinaryPredicateOp::In, proto_expr::BinaryPredicateOp::In)]
    #[case(BinaryPredicateOp::MapHasKey, proto_expr::BinaryPredicateOp::MapHasKey)]
    fn from_binary_predicate_op(
        #[case] op: BinaryPredicateOp,
        #[case] expected: proto_expr::BinaryPredicateOp,
    ) {
        assert_eq!(
            proto_expr::BinaryPredicateOp::from(op) as i32,
            expected as i32
        );
    }

    #[rstest]
    #[case(JunctionPredicateOp::And, proto_expr::JunctionPredicateOp::And)]
    #[case(JunctionPredicateOp::Or, proto_expr::JunctionPredicateOp::Or)]
    fn from_junction_predicate_op(
        #[case] op: JunctionPredicateOp,
        #[case] expected: proto_expr::JunctionPredicateOp,
    ) {
        assert_eq!(
            proto_expr::JunctionPredicateOp::from(op) as i32,
            expected as i32
        );
    }

    // === Scalars ===

    #[rstest]
    #[case(Scalar::Integer(7), "integer")]
    #[case(Scalar::Long(7), "long")]
    #[case(Scalar::Short(7), "short")]
    #[case(Scalar::Byte(7), "byte")]
    #[case(Scalar::Float(1.5), "float")]
    #[case(Scalar::Double(1.5), "double")]
    #[case(Scalar::String("hi".into()), "string")]
    #[case(Scalar::Boolean(true), "boolean")]
    #[case(Scalar::Timestamp(9), "timestamp")]
    #[case(Scalar::TimestampNtz(9), "timestamp_ntz")]
    #[case(Scalar::Date(9), "date")]
    #[case(Scalar::Binary(vec![1, 2, 3]), "binary")]
    #[case(
        Scalar::Decimal(
            DecimalData::try_new(1234i128, DecimalType::try_new(10, 2).unwrap()).unwrap(),
        ),
        "decimal"
    )]
    #[case(Scalar::Null(DataType::LONG), "null")]
    #[case(
        Scalar::Struct(
            StructData::try_new(
                schema_ref! { nullable "a": INTEGER },
                vec![Scalar::Integer(1)],
            )
            .unwrap(),
        ),
        "struct"
    )]
    #[case(
        Scalar::Array(
            ArrayData::try_new(ArrayType::new(DataType::INTEGER, false), [1, 2, 3]).unwrap(),
        ),
        "array"
    )]
    #[case(
        Scalar::Map(
            MapData::try_new(MapType::new(DataType::STRING, DataType::INTEGER, false), [("k", 1)])
                .unwrap(),
        ),
        "map"
    )]
    fn from_scalar(#[case] value: Scalar, #[case] expected: &str) {
        use proto_expr::scalar::Value;
        let kind = match proto_expr::Scalar::from(&value).value.unwrap() {
            Value::Integer(_) => "integer",
            Value::Long(_) => "long",
            Value::Short(_) => "short",
            Value::Byte(_) => "byte",
            Value::Float(_) => "float",
            Value::Double(_) => "double",
            Value::String(_) => "string",
            Value::Boolean(_) => "boolean",
            Value::Timestamp(_) => "timestamp",
            Value::TimestampNtz(_) => "timestamp_ntz",
            Value::IntervalYearMonth(_) => "interval_year_month",
            Value::IntervalDayTime(_) => "interval_day_time",
            Value::Date(_) => "date",
            Value::Binary(_) => "binary",
            Value::Decimal(_) => "decimal",
            Value::Null(_) => "null",
            Value::Struct(_) => "struct",
            Value::Array(_) => "array",
            Value::Map(_) => "map",
        };
        assert_eq!(kind, expected);
    }

    #[rstest]
    #[case(
        Scalar::interval_year_month(30, IntervalYearToMonthType::IntervalYearToMonth).unwrap(),
        proto_expr::scalar::Value::IntervalYearMonth(30)
    )]
    #[case(
        Scalar::interval_year_month(24, IntervalYearToMonthType::IntervalYear).unwrap(),
        proto_expr::scalar::Value::IntervalYearMonth(24)
    )]
    #[case(
        Scalar::interval_year_month(30, IntervalYearToMonthType::IntervalMonth).unwrap(),
        proto_expr::scalar::Value::IntervalYearMonth(30)
    )]
    #[case(
        Scalar::interval_year_month(i32::MIN, IntervalYearToMonthType::IntervalYearToMonth).unwrap(),
        proto_expr::scalar::Value::IntervalYearMonth(i32::MIN)
    )]
    #[case(
        Scalar::interval_day_time(-5, IntervalDayToSecondType::IntervalDayToSecond).unwrap(),
        proto_expr::scalar::Value::IntervalDayTime(-5)
    )]
    #[case(
        Scalar::interval_day_time(i64::MAX, IntervalDayToSecondType::IntervalDayToSecond).unwrap(),
        proto_expr::scalar::Value::IntervalDayTime(i64::MAX)
    )]
    #[case(
        Scalar::interval_day_time(86_400_000_000, IntervalDayToSecondType::IntervalDay).unwrap(),
        proto_expr::scalar::Value::IntervalDayTime(86_400_000_000)
    )]
    #[case(
        Scalar::interval_day_time(93_600_000_000, IntervalDayToSecondType::IntervalDayToHour).unwrap(),
        proto_expr::scalar::Value::IntervalDayTime(93_600_000_000)
    )]
    fn from_interval_scalar_preserves_payload(
        #[case] scalar: Scalar,
        #[case] expected: proto_expr::scalar::Value,
    ) {
        assert_eq!(scalar_value_of(scalar), expected);
    }

    #[rstest]
    #[case(IntervalYearToMonthType::IntervalYear)]
    #[case(IntervalYearToMonthType::IntervalMonth)]
    #[case(IntervalYearToMonthType::IntervalYearToMonth)]
    fn from_interval_year_month_null_encodes_generic_type(#[case] dtype: IntervalYearToMonthType) {
        let scalar = Scalar::Null(DataType::interval_year_month(dtype));
        let proto_expr::scalar::Value::Null(data_type) = scalar_value_of(scalar) else {
            panic!("expected a null scalar");
        };

        let decoded = DataType::try_from(data_type).unwrap();
        assert_eq!(decoded, DataType::INTERVAL_YEAR_MONTH);
    }

    #[rstest]
    #[case(IntervalDayToSecondType::IntervalDay)]
    #[case(IntervalDayToSecondType::IntervalHour)]
    #[case(IntervalDayToSecondType::IntervalMinute)]
    #[case(IntervalDayToSecondType::IntervalSecond)]
    #[case(IntervalDayToSecondType::IntervalDayToHour)]
    #[case(IntervalDayToSecondType::IntervalDayToMinute)]
    #[case(IntervalDayToSecondType::IntervalDayToSecond)]
    #[case(IntervalDayToSecondType::IntervalHourToMinute)]
    #[case(IntervalDayToSecondType::IntervalHourToSecond)]
    #[case(IntervalDayToSecondType::IntervalMinuteToSecond)]
    fn from_interval_day_time_null_encodes_generic_type(#[case] dtype: IntervalDayToSecondType) {
        let scalar = Scalar::Null(DataType::interval_day_time(dtype));
        let proto_expr::scalar::Value::Null(data_type) = scalar_value_of(scalar) else {
            panic!("expected a null scalar");
        };
        assert_eq!(
            DataType::try_from(data_type).unwrap(),
            DataType::INTERVAL_DAY_TIME
        );
    }

    #[test]
    fn from_decimal_data() {
        let decimal = DecimalData::try_new(1234i128, DecimalType::try_new(10, 2).unwrap()).unwrap();
        let proto_expr::scalar::Value::Decimal(decimal) = scalar_value_of(Scalar::Decimal(decimal))
        else {
            panic!("expected a decimal scalar");
        };
        assert_eq!(decimal.bits, 1234i128.to_be_bytes().to_vec());
        let decimal_type = decimal.decimal_type.expect("decimal type present");
        assert_eq!((decimal_type.precision, decimal_type.scale), (10, 2));
    }

    #[test]
    fn from_struct_data() {
        let struct_data = StructData::try_new(
            schema_ref! { nullable "a": INTEGER },
            vec![Scalar::Integer(1)],
        )
        .unwrap();
        let proto_expr::scalar::Value::Struct(struct_data) =
            scalar_value_of(Scalar::Struct(struct_data))
        else {
            panic!("expected a struct scalar");
        };
        assert_eq!(struct_data.fields.len(), 1);
        assert_eq!(struct_data.values.len(), 1);
        assert_eq!(struct_data.fields[0].name, "a");
    }

    #[test]
    fn from_array_data() {
        let array_data =
            ArrayData::try_new(ArrayType::new(DataType::INTEGER, false), [1, 2, 3]).unwrap();
        let proto_expr::scalar::Value::Array(array_data) =
            scalar_value_of(Scalar::Array(array_data))
        else {
            panic!("expected an array scalar");
        };
        assert!(array_data.array_type.is_some());
        assert_eq!(array_data.elements.len(), 3);
    }

    #[test]
    fn from_map_data() {
        let map_data = MapData::try_new(
            MapType::new(DataType::STRING, DataType::INTEGER, false),
            [("k", 1)],
        )
        .unwrap();
        let proto_expr::scalar::Value::Map(map_data) = scalar_value_of(Scalar::Map(map_data))
        else {
            panic!("expected a map scalar");
        };
        assert!(map_data.map_type.is_some());
        assert_eq!(map_data.pairs.len(), 1);
        assert!(map_data.pairs[0].key.is_some());
        assert!(map_data.pairs[0].value.is_some());
    }

    // === Schema ===

    #[cfg(feature = "udt-in-dev")]
    #[test]
    fn round_trip_user_defined_annotation() {
        let value = serde_json::json!({
            "type": "udt", "sqlType": "long", "class": "Id", "pyClass": null,
            "extension": "opaque"
        });
        let data_type: DataType = serde_json::from_value(value.clone()).unwrap();
        let decoded = DataType::try_from(proto_schema::DataType::from(&data_type)).unwrap();
        assert_eq!(serde_json::to_value(decoded).unwrap(), value);
    }

    #[test]
    fn reject_user_defined_proto_without_physical_type() {
        let proto = proto_schema::DataType {
            kind: Some(proto_schema::data_type::Kind::UserDefined(Box::new(
                proto_schema::UserDefinedType {
                    sql_type: None,
                    annotation: Default::default(),
                },
            ))),
        };
        let error = DataType::try_from(proto).unwrap_err();
        #[cfg(feature = "udt-in-dev")]
        assert!(error.to_string().contains("missing sql_type"));
        #[cfg(not(feature = "udt-in-dev"))]
        assert!(error.to_string().contains("udt-in-dev"));
    }

    #[cfg(feature = "udt-in-dev")]
    #[rstest]
    #[case::reserved_key(true)]
    #[case::nested_udt(false)]
    fn proto_decode_rejects_invalid_udt(#[case] reserved_key: bool) {
        let inner = proto_schema::UserDefinedType {
            sql_type: Some(Box::new(proto_schema::DataType::from(&DataType::LONG))),
            annotation: Default::default(),
        };
        let invalid = proto_schema::UserDefinedType {
            sql_type: Some(Box::new(if reserved_key {
                proto_schema::DataType::from(&DataType::LONG)
            } else {
                proto_schema::DataType {
                    kind: Some(proto_schema::data_type::Kind::UserDefined(Box::new(inner))),
                }
            })),
            annotation: if reserved_key {
                [(
                    "type".into(),
                    proto_schema::UserDefinedAnnotationValue { value: None },
                )]
                .into()
            } else {
                Default::default()
            },
        };
        let proto = proto_schema::DataType {
            kind: Some(proto_schema::data_type::Kind::UserDefined(Box::new(
                invalid,
            ))),
        };
        let error = DataType::try_from(proto).unwrap_err();
        assert!(error.to_string().contains(if reserved_key {
            "reserved"
        } else {
            "another UDT"
        }));
    }

    #[rstest]
    #[case(DataType::INTEGER, "primitive")]
    #[case(ArrayType::new(DataType::INTEGER, true).into(), "array")]
    #[case(DataType::from(schema! { nullable "a": INTEGER }), "struct")]
    #[case(MapType::new(DataType::STRING, DataType::INTEGER, true).into(), "map")]
    #[case(DataType::unshredded_variant(), "variant")]
    #[case(DataType::file_type(), "file")]
    fn from_data_type(#[case] value: DataType, #[case] expected: &str) {
        use proto_schema::data_type::Kind;
        let kind = match proto_schema::DataType::from(&value).kind.unwrap() {
            Kind::Primitive(_) => "primitive",
            Kind::Array(_) => "array",
            Kind::Struct(_) => "struct",
            Kind::Map(_) => "map",
            Kind::Variant(_) => "variant",
            Kind::UserDefined(_) => "udt",
            Kind::File(_) => "file",
        };
        assert_eq!(kind, expected);
    }

    #[rstest]
    #[case(PrimitiveType::String, proto_schema::SimplePrimitiveType::String)]
    #[case(PrimitiveType::Long, proto_schema::SimplePrimitiveType::Long)]
    #[case(PrimitiveType::Integer, proto_schema::SimplePrimitiveType::Integer)]
    #[case(PrimitiveType::Short, proto_schema::SimplePrimitiveType::Short)]
    #[case(PrimitiveType::Byte, proto_schema::SimplePrimitiveType::Byte)]
    #[case(PrimitiveType::Float, proto_schema::SimplePrimitiveType::Float)]
    #[case(PrimitiveType::Double, proto_schema::SimplePrimitiveType::Double)]
    #[case(PrimitiveType::Boolean, proto_schema::SimplePrimitiveType::Boolean)]
    #[case(PrimitiveType::Binary, proto_schema::SimplePrimitiveType::Binary)]
    #[case(PrimitiveType::Date, proto_schema::SimplePrimitiveType::Date)]
    #[case(PrimitiveType::Timestamp, proto_schema::SimplePrimitiveType::Timestamp)]
    #[case(
        PrimitiveType::TimestampNtz,
        proto_schema::SimplePrimitiveType::TimestampNtz
    )]
    #[case(PrimitiveType::Void, proto_schema::SimplePrimitiveType::Void)]
    #[case(
        PrimitiveType::interval_year_month(IntervalYearToMonthType::IntervalYearToMonth),
        proto_schema::SimplePrimitiveType::IntervalYearMonth
    )]
    #[case(
        PrimitiveType::interval_year_month(IntervalYearToMonthType::IntervalYear),
        proto_schema::SimplePrimitiveType::IntervalYearMonth
    )]
    #[case(
        PrimitiveType::interval_year_month(IntervalYearToMonthType::IntervalMonth),
        proto_schema::SimplePrimitiveType::IntervalYearMonth
    )]
    #[case(
        PrimitiveType::interval_day_time(IntervalDayToSecondType::IntervalDayToSecond),
        proto_schema::SimplePrimitiveType::IntervalDayTime
    )]
    #[case(
        PrimitiveType::interval_day_time(IntervalDayToSecondType::IntervalDay),
        proto_schema::SimplePrimitiveType::IntervalDayTime
    )]
    #[case(
        PrimitiveType::interval_day_time(IntervalDayToSecondType::IntervalMinuteToSecond),
        proto_schema::SimplePrimitiveType::IntervalDayTime
    )]
    fn from_primitive_type(
        #[case] primitive: PrimitiveType,
        #[case] expected: proto_schema::SimplePrimitiveType,
    ) {
        let Some(proto_schema::primitive_type::Kind::Simple(simple)) =
            proto_schema::PrimitiveType::from(&primitive).kind
        else {
            panic!("expected a simple primitive type");
        };
        assert_eq!(simple, expected as i32);
    }

    #[test]
    fn from_decimal_type() {
        let primitive = PrimitiveType::decimal(10, 2).unwrap();
        let Some(proto_schema::primitive_type::Kind::Decimal(decimal)) =
            proto_schema::PrimitiveType::from(&primitive).kind
        else {
            panic!("expected a decimal primitive type");
        };
        assert_eq!((decimal.precision, decimal.scale), (10, 2));
    }

    #[rstest]
    #[case(true)]
    #[case(false)]
    fn from_array_type(#[case] contains_null: bool) {
        let proto =
            proto_schema::ArrayType::from(&ArrayType::new(DataType::INTEGER, contains_null));
        assert!(proto.element_type.is_some());
        assert_eq!(proto.contains_null, contains_null);
    }

    #[rstest]
    #[case(true)]
    #[case(false)]
    fn from_map_type(#[case] value_contains_null: bool) {
        let proto = proto_schema::MapType::from(&MapType::new(
            DataType::STRING,
            DataType::INTEGER,
            value_contains_null,
        ));
        assert!(proto.key_type.is_some());
        assert!(proto.value_type.is_some());
        assert_eq!(proto.value_contains_null, value_contains_null);
    }

    #[test]
    fn from_struct_type() {
        let struct_type = schema! {
            nullable "a": INTEGER,
            not_null "b": STRING,
        };
        let proto = proto_schema::StructType::from(&struct_type);
        assert_eq!(proto.fields.len(), 2);
        assert!(proto.fields[0].nullable);
        assert!(!proto.fields[1].nullable);
    }

    #[test]
    fn from_struct_field() {
        let field = StructField::nullable("a", DataType::INTEGER)
            .with_metadata([("k", MetadataValue::Number(7))]);
        let proto = proto_schema::StructField::from(&field);
        assert_eq!(proto.name, "a");
        assert!(proto.nullable);
        assert!(proto.data_type.is_some());
        assert_eq!(
            proto.metadata["k"].value,
            Some(proto_schema::metadata_value::Value::Number(7))
        );
    }

    #[rstest]
    #[case(
        MetadataValue::Number(5),
        proto_schema::metadata_value::Value::Number(5)
    )]
    #[case(
        MetadataValue::String("s".to_string()),
        proto_schema::metadata_value::Value::String("s".to_string())
    )]
    #[case(
        MetadataValue::Boolean(true),
        proto_schema::metadata_value::Value::Boolean(true)
    )]
    #[case(
        MetadataValue::Other(serde_json::json!([1, 2])),
        proto_schema::metadata_value::Value::OtherJson("[1,2]".to_string())
    )]
    fn from_metadata_value(
        #[case] metadata: MetadataValue,
        #[case] expected: proto_schema::metadata_value::Value,
    ) {
        assert_eq!(
            proto_schema::MetadataValue::from(&metadata).value.unwrap(),
            expected
        );
    }

    // === Schema decode (proto -> kernel) ===

    /// Round-trips a [`DataType`] through its proto form and back, asserting it is unchanged.
    fn assert_data_type_round_trips(data_type: DataType) {
        let decoded = DataType::try_from(proto_schema::DataType::from(&data_type));
        assert_eq!(decoded.expect("decode succeeds"), data_type);
    }

    /// Round-trips a [`StructType`] through its proto form and back, asserting it is unchanged.
    fn assert_schema_round_trips(schema: StructType) {
        let decoded = StructType::try_from(proto_schema::StructType::from(&schema));
        assert_eq!(decoded.expect("decode succeeds"), schema);
    }

    #[rstest]
    fn round_trip_primitive(
        #[values(
            PrimitiveType::String,
            PrimitiveType::Long,
            PrimitiveType::Integer,
            PrimitiveType::Short,
            PrimitiveType::Byte,
            PrimitiveType::Float,
            PrimitiveType::Double,
            PrimitiveType::Boolean,
            PrimitiveType::Binary,
            PrimitiveType::Date,
            PrimitiveType::Timestamp,
            PrimitiveType::TimestampNtz,
            PrimitiveType::Void,
            PrimitiveType::interval_year_month(IntervalYearToMonthType::IntervalYearToMonth),
            PrimitiveType::interval_day_time(IntervalDayToSecondType::IntervalDayToSecond)
        )]
        primitive: PrimitiveType,
    ) {
        assert_data_type_round_trips(DataType::Primitive(primitive));
    }

    #[rstest]
    #[case(1, 0)]
    #[case(10, 2)]
    #[case(38, 0)]
    #[case(38, 38)]
    fn round_trip_decimal(#[case] precision: u8, #[case] scale: u8) {
        assert_data_type_round_trips(DataType::Primitive(
            PrimitiveType::decimal(precision, scale).unwrap(),
        ));
    }

    #[cfg(feature = "geo-type-in-dev")]
    #[rstest]
    #[case(GeometryType::try_new("OGC:CRS84").unwrap())]
    #[case(GeometryType::try_new("EPSG:4326").unwrap())]
    fn round_trip_geometry(#[case] geometry: GeometryType) {
        assert_data_type_round_trips(DataType::Primitive(PrimitiveType::Geometry(Box::new(
            geometry,
        ))));
    }

    #[cfg(feature = "geo-type-in-dev")]
    #[rstest]
    fn round_trip_geography(
        #[values("OGC:CRS84", "EPSG:4326")] crs: &str,
        #[values(
            EdgeInterpolationAlgorithm::Spherical,
            EdgeInterpolationAlgorithm::Vincenty,
            EdgeInterpolationAlgorithm::Thomas,
            EdgeInterpolationAlgorithm::Andoyer,
            EdgeInterpolationAlgorithm::Karney
        )]
        algorithm: EdgeInterpolationAlgorithm,
    ) {
        let geography = GeographyType::try_new(crs, algorithm).unwrap();
        assert_data_type_round_trips(DataType::Primitive(PrimitiveType::Geography(Box::new(
            geography,
        ))));
    }

    #[cfg(feature = "geo-type-in-dev")]
    #[rstest]
    #[case(EdgeInterpolationAlgorithm::Spherical, 1)]
    #[case(EdgeInterpolationAlgorithm::Vincenty, 2)]
    #[case(EdgeInterpolationAlgorithm::Thomas, 3)]
    #[case(EdgeInterpolationAlgorithm::Andoyer, 4)]
    #[case(EdgeInterpolationAlgorithm::Karney, 5)]
    fn edge_algo_proto_discriminant_is_stable(
        #[case] algorithm: EdgeInterpolationAlgorithm,
        #[case] proto_tag: i32,
    ) {
        assert_eq!(EdgeAlgo::from(&algorithm) as i32, proto_tag);
        let proto = EdgeAlgo::try_from(proto_tag).unwrap();
        assert_eq!(
            EdgeInterpolationAlgorithm::try_from(proto).unwrap(),
            algorithm
        );
    }

    #[rstest]
    #[case(DataType::from(ArrayType::new(DataType::INTEGER, true)))]
    #[case(DataType::from(ArrayType::new(DataType::STRING, false)))]
    #[case(DataType::from(MapType::new(DataType::STRING, DataType::LONG, true)))]
    #[case(DataType::from(MapType::new(DataType::INTEGER, DataType::BOOLEAN, false)))]
    #[case(DataType::from(ArrayType::new(
        MapType::new(DataType::STRING, DataType::LONG, true),
        true
    )))]
    #[case(DataType::from(schema! {
        nullable "a": INTEGER,
        not_null "b": STRING,
    }))]
    fn round_trip_composite(#[case] data_type: DataType) {
        assert_data_type_round_trips(data_type);
    }

    #[rstest]
    #[case(MetadataValue::Number(7))]
    #[case(MetadataValue::String("hello".to_string()))]
    #[case(MetadataValue::Boolean(true))]
    #[case(MetadataValue::Other(serde_json::json!({"nested": [1, 2, 3]})))]
    fn round_trip_field_metadata(#[case] value: MetadataValue) {
        let field = StructField::nullable("f", DataType::INTEGER).with_metadata([("k", value)]);
        let decoded = StructField::try_from(proto_schema::StructField::from(&field));
        assert_eq!(decoded.expect("decode succeeds"), field);
    }

    #[test]
    fn round_trip_full_schema() {
        let schema = schema! {
            (StructField::nullable("id", DataType::LONG)
                .with_metadata([("k", MetadataValue::Number(7))])),
            not_null "name": STRING,
            nullable "scores": [ nullable INTEGER ],
            nullable "attrs": { STRING => nullable LONG },
            nullable "price": (PrimitiveType::decimal(10, 2).unwrap()),
            nullable "nested": { not_null "inner": BOOLEAN },
        };
        assert_schema_round_trips(schema);
    }

    /// The proto `VariantType` is currently opaque, so any variant (even a shredded one)
    /// decodes to the canonical unshredded form rather than round-tripping its inner struct.
    #[test]
    fn variant_decodes_to_unshredded() {
        let shredded = DataType::Variant(Box::new(schema! {
            not_null "metadata": BINARY,
            not_null "value": BINARY,
            nullable "typed_value": INTEGER,
        }));
        let decoded = DataType::try_from(proto_schema::DataType::from(&shredded));
        assert_eq!(
            decoded.expect("decode succeeds"),
            DataType::unshredded_variant()
        );
    }

    /// A `file` keeps its logical type on the wire: it must decode back to a `file`, not to the
    /// plain struct it is physically stored as. Covers a top-level column and nested positions.
    #[test]
    fn file_round_trips() {
        use crate::schema::StructField;
        let schema = StructType::new_unchecked([
            StructField::nullable("f", DataType::file_type()),
            StructField::nullable("arr", ArrayType::new(DataType::file_type(), true)),
            StructField::nullable(
                "m",
                MapType::new(DataType::STRING, DataType::file_type(), true),
            ),
        ]);
        assert_schema_round_trips(schema);
    }

    // Builds a proto `DataType::Primitive` with the given (possibly malformed) primitive kind.
    fn primitive_data_type(
        kind: Option<proto_schema::primitive_type::Kind>,
    ) -> proto_schema::DataType {
        proto_schema::DataType {
            kind: Some(proto_schema::data_type::Kind::Primitive(
                proto_schema::PrimitiveType { kind },
            )),
        }
    }

    fn simple_primitive_data_type(value: i32) -> proto_schema::DataType {
        primitive_data_type(Some(proto_schema::primitive_type::Kind::Simple(value)))
    }

    fn decimal_data_type(precision: u32, scale: u32) -> proto_schema::DataType {
        primitive_data_type(Some(proto_schema::primitive_type::Kind::Decimal(
            proto_schema::DecimalType { precision, scale },
        )))
    }

    #[rstest]
    #[case::missing_data_type_kind(proto_schema::DataType { kind: None })]
    #[case::missing_primitive_kind(primitive_data_type(None))]
    #[case::unspecified_primitive(simple_primitive_data_type(
        proto_schema::SimplePrimitiveType::Unspecified as i32
    ))]
    #[case::unknown_primitive(simple_primitive_data_type(9999))]
    #[case::decimal_zero_precision(decimal_data_type(0, 0))]
    #[case::decimal_precision_too_large(decimal_data_type(39, 0))]
    #[case::decimal_scale_exceeds_precision(decimal_data_type(5, 6))]
    #[case::decimal_precision_out_of_u8_range(decimal_data_type(256, 0))]
    #[case::array_missing_element_type(proto_schema::DataType {
        kind: Some(proto_schema::data_type::Kind::Array(Box::new(proto_schema::ArrayType {
            element_type: None,
            contains_null: true,
        }))),
    })]
    #[case::map_missing_key_type(proto_schema::DataType {
        kind: Some(proto_schema::data_type::Kind::Map(Box::new(proto_schema::MapType {
            key_type: None,
            value_type: Some(Box::new(proto_schema::DataType::from(&DataType::STRING))),
            value_contains_null: true,
        }))),
    })]
    #[case::map_missing_value_type(proto_schema::DataType {
        kind: Some(proto_schema::data_type::Kind::Map(Box::new(proto_schema::MapType {
            key_type: Some(Box::new(proto_schema::DataType::from(&DataType::STRING))),
            value_type: None,
            value_contains_null: true,
        }))),
    })]
    fn data_type_decode_rejects_invalid(#[case] proto: proto_schema::DataType) {
        assert!(DataType::try_from(proto).is_err());
    }

    #[test]
    fn struct_field_decode_rejects_missing_data_type() {
        let proto = proto_schema::StructField {
            name: "f".to_string(),
            data_type: None,
            nullable: true,
            metadata: Default::default(),
        };
        assert!(StructField::try_from(proto).is_err());
    }

    #[rstest]
    #[case::missing_value(proto_schema::MetadataValue { value: None })]
    #[case::invalid_other_json(proto_schema::MetadataValue {
        value: Some(proto_schema::metadata_value::Value::OtherJson("not json".to_string())),
    })]
    fn metadata_value_decode_rejects_invalid(#[case] proto: proto_schema::MetadataValue) {
        assert!(MetadataValue::try_from(proto).is_err());
    }

    #[rstest]
    #[case::integer(Scalar::Integer(7))]
    #[case::long(Scalar::Long(i64::MAX))]
    #[case::short(Scalar::Short(i16::MIN))]
    #[case::byte(Scalar::Byte(i8::MIN))]
    #[case::float(Scalar::Float(1.25))]
    #[case::double(Scalar::Double(-1.25))]
    #[case::string(Scalar::String("a/b%20c".into()))]
    #[case::boolean(Scalar::Boolean(true))]
    #[case::timestamp(Scalar::Timestamp(1_234_567))]
    #[case::timestamp_ntz(Scalar::TimestampNtz(-1_234_567))]
    #[case::date(Scalar::Date(-7))]
    #[case::binary(Scalar::Binary(vec![0, 128, 255]))]
    #[case::decimal(Scalar::decimal(-1234, 8, 2).unwrap())]
    #[case::year_month(Scalar::interval_year_month(-15, IntervalYearToMonthType::IntervalYearToMonth).unwrap())]
    #[case::day_time(Scalar::interval_day_time(-7, IntervalDayToSecondType::IntervalDayToSecond).unwrap())]
    #[case::null(Scalar::Null(DataType::DATE))]
    fn primitive_struct_proto_decodes_typed_values(#[case] value: Scalar) {
        let proto = proto_expr::StructData {
            fields: vec![(&StructField::nullable("p", value.data_type())).into()],
            values: vec![(&value).into()],
        };
        let decoded = proto.try_into_primitive_map().unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded["p"], value);
    }

    #[rstest]
    #[case::empty_decimal(vec![], false)]
    #[case::oversized_decimal(vec![0; 17], false)]
    #[case::positive_decimal(vec![1], true)]
    #[case::negative_decimal(vec![0xff], true)]
    fn primitive_struct_proto_checks_decimal_encoding(#[case] bits: Vec<u8>, #[case] valid: bool) {
        // GIVEN: a signed decimal payload or an invalid encoded byte length.
        let negative = bits.first() == Some(&0xff);
        let proto = proto_expr::StructData {
            fields: vec![
                (&StructField::not_null("p", Scalar::decimal(1, 3, 0).unwrap().data_type())).into(),
            ],
            values: vec![proto_expr::Scalar {
                value: Some(proto_expr::scalar::Value::Decimal(
                    proto_expr::DecimalData {
                        bits,
                        decimal_type: Some(proto_schema::DecimalType {
                            precision: 3,
                            scale: 0,
                        }),
                    },
                )),
            }],
        };
        // WHEN: protobuf conversion checks the payload and restores its sign.
        let result = proto.try_into_primitive_map();
        // THEN: valid bytes preserve the value; malformed lengths return an error.
        if valid {
            assert_eq!(
                result.unwrap()["p"],
                Scalar::decimal(if negative { -1 } else { 1 }, 3, 0).unwrap()
            );
        } else {
            assert!(result.is_err());
        }
    }

    #[rstest]
    #[case::length("length")]
    #[case::missing_type("missing_type")]
    #[case::missing_value("missing_value")]
    #[case::duplicate("duplicate")]
    #[case::wrong_type("wrong_type")]
    #[case::required_null("required_null")]
    #[case::wrong_null_type("wrong_null_type")]
    #[case::short_overflow("short_overflow")]
    #[case::byte_overflow("byte_overflow")]
    #[case::nested_type("nested_type")]
    #[case::nested_value("nested_value")]
    #[case::decimal_type("decimal_type")]
    #[case::decimal_precision("decimal_precision")]
    #[case::interval_type("interval_type")]
    fn primitive_struct_proto_rejects_invalid_values(#[case] invalid: &str) {
        // GIVEN: an otherwise valid primitive partition record with one malformed part.
        let mut proto = proto_expr::StructData {
            fields: vec![(&StructField::not_null("p", DataType::INTEGER)).into()],
            values: vec![(&Scalar::Integer(7)).into()],
        };
        match invalid {
            "length" => proto.values.clear(),
            "missing_type" => proto.fields[0].data_type = None,
            "missing_value" => proto.values[0].value = None,
            "duplicate" => {
                proto.fields.push(proto.fields[0].clone());
                proto.values.push(proto.values[0].clone());
            }
            "wrong_type" => proto.values[0] = (&Scalar::Long(7)).into(),
            "required_null" => proto.values[0] = (&Scalar::Null(DataType::INTEGER)).into(),
            "wrong_null_type" => {
                proto.fields[0].nullable = true;
                proto.values[0] = (&Scalar::Null(DataType::STRING)).into();
            }
            "short_overflow" => {
                proto.fields[0].data_type = Some((&DataType::SHORT).into());
                proto.values[0].value = Some(proto_expr::scalar::Value::Short(32768));
            }
            "byte_overflow" => {
                proto.fields[0].data_type = Some((&DataType::BYTE).into());
                proto.values[0].value = Some(proto_expr::scalar::Value::Byte(-129));
            }
            "nested_type" => {
                proto.fields[0].data_type =
                    Some((&DataType::from(ArrayType::new(DataType::INTEGER, true))).into())
            }
            "nested_value" => {
                proto.values[0].value = Some(proto_expr::scalar::Value::Struct(
                    proto_expr::StructData::default(),
                ))
            }
            "decimal_type" | "decimal_precision" => {
                proto.fields[0].data_type =
                    Some((&Scalar::decimal(1, 1, 0).unwrap().data_type()).into());
                proto.values[0].value = Some(proto_expr::scalar::Value::Decimal(
                    proto_expr::DecimalData {
                        bits: vec![127],
                        decimal_type: (invalid == "decimal_precision").then_some(
                            proto_schema::DecimalType {
                                precision: 1,
                                scale: 0,
                            },
                        ),
                    },
                ));
            }
            "interval_type" => {
                proto.values[0].value = Some(proto_expr::scalar::Value::IntervalYearMonth(7))
            }
            _ => unreachable!(),
        }
        // WHEN: the record crosses the shared primitive conversion boundary.
        let result = proto.try_into_primitive_map();
        // THEN: malformed values cannot become apparently valid partition scalars.
        assert!(result.is_err());
    }
}
