#include "util/sql_generator.hpp"

#include "duckdb/common/types/value.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"

#include <sstream>
#include <string>
#include <vector>
#include <algorithm>

namespace duckdb {

// ---------------------------------------------------------------------------
// EscapeIdentifier
// ---------------------------------------------------------------------------

std::string KeboolaSqlGenerator::EscapeIdentifier(const std::string &name) {
    std::string result = "\"";
    for (char c : name) {
        if (c == '"') {
            result += "\"\""; // double up double-quotes
        } else {
            result += c;
        }
    }
    result += '"';
    return result;
}

// ---------------------------------------------------------------------------
// EscapeStringLiteral
// ---------------------------------------------------------------------------

std::string KeboolaSqlGenerator::EscapeStringLiteral(const std::string &value) {
    std::string result = "'";
    for (char c : value) {
        if (c == '\'') {
            result += "''";
        } else {
            result += c;
        }
    }
    result += '\'';
    return result;
}

// ---------------------------------------------------------------------------
// ValueToSqlLiteral
// ---------------------------------------------------------------------------

std::string KeboolaSqlGenerator::ValueToSqlLiteral(const Value &val) {
    if (val.IsNull()) {
        return "NULL";
    }

    switch (val.type().id()) {
        case LogicalTypeId::BOOLEAN:
            return val.GetValue<bool>() ? "TRUE" : "FALSE";
        case LogicalTypeId::TINYINT:
        case LogicalTypeId::SMALLINT:
        case LogicalTypeId::INTEGER:
        case LogicalTypeId::BIGINT:
        case LogicalTypeId::UTINYINT:
        case LogicalTypeId::USMALLINT:
        case LogicalTypeId::UINTEGER:
        case LogicalTypeId::UBIGINT:
        case LogicalTypeId::HUGEINT:
        case LogicalTypeId::FLOAT:
        case LogicalTypeId::DOUBLE:
        case LogicalTypeId::DECIMAL:
            return val.ToString();
        case LogicalTypeId::DATE:
            return "DATE " + EscapeStringLiteral(val.ToString());
        case LogicalTypeId::TIMESTAMP:
            return "TIMESTAMP " + EscapeStringLiteral(val.ToString());
        case LogicalTypeId::TIMESTAMP_TZ:
            // Leave as plain string — Snowflake implicitly casts to TIMESTAMP_TZ
            // and preserves the timezone offset. Using TIMESTAMP keyword would
            // create TIMESTAMP_NTZ (Snowflake default) and silently discard the offset.
            return EscapeStringLiteral(val.ToString());
        default:
            // VARCHAR and other types — quote as strings
            return EscapeStringLiteral(val.ToString());
    }
}

// ---------------------------------------------------------------------------
// FilterToSql
// ---------------------------------------------------------------------------

std::string KeboolaSqlGenerator::FilterToSql(const std::string &col_name,
                                               const TableFilter &filter) {
    // DuckDB 2.0 pushes every runtime filter as an ExpressionFilter.
    if (filter.filter_type != TableFilterType::EXPRESSION_FILTER) {
        return "";
    }
    const auto &ef = filter.Cast<ExpressionFilter>();
    if (!ef.expr || !ef.column_indexes.empty()) {
        return ""; // multi-column filter — skip
    }
    return FilterExpressionToSql(col_name, *ef.expr);
}

std::string KeboolaSqlGenerator::FilterExpressionToSql(const std::string &col_name,
                                                         const Expression &expr) {
    std::string col = EscapeIdentifier(col_name);

    if (BoundComparisonExpression::IsComparison(expr)) {
        ExpressionType comparison_type;
        auto constant = ExpressionFilter::TryGetColumnConstantComparison(
            expr.Cast<BoundFunctionExpression>(), comparison_type);
        if (!constant) {
            return "";
        }
        std::string op;
        switch (comparison_type) {
            case ExpressionType::COMPARE_EQUAL:            op = "=";  break;
            case ExpressionType::COMPARE_NOTEQUAL:         op = "<>"; break;
            case ExpressionType::COMPARE_LESSTHAN:         op = "<";  break;
            case ExpressionType::COMPARE_LESSTHANOREQUALTO: op = "<="; break;
            case ExpressionType::COMPARE_GREATERTHAN:      op = ">";  break;
            case ExpressionType::COMPARE_GREATERTHANOREQUALTO: op = ">="; break;
            default:
                return ""; // unsupported comparison — skip
        }
        return col + " " + op + " " + ValueToSqlLiteral(constant->GetValue());
    }

    switch (expr.GetExpressionClass()) {
        case ExpressionClass::BOUND_OPERATOR: {
            const auto &op_expr = expr.Cast<BoundOperatorExpression>();
            const auto &children = op_expr.GetChildren();
            if (children.empty() || !ExpressionFilter::IsSimpleFilterColumnRef(*children[0])) {
                return "";
            }
            switch (expr.GetExpressionType()) {
                case ExpressionType::OPERATOR_IS_NULL:
                    return col + " IS NULL";
                case ExpressionType::OPERATOR_IS_NOT_NULL:
                    return col + " IS NOT NULL";
                case ExpressionType::COMPARE_IN: {
                    if (children.size() == 1) {
                        return "FALSE"; // IN () is always false
                    }
                    std::ostringstream oss;
                    oss << col << " IN (";
                    for (size_t i = 1; i < children.size(); i++) {
                        if (children[i]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
                            return "";
                        }
                        if (i > 1) oss << ", ";
                        oss << ValueToSqlLiteral(children[i]->Cast<BoundConstantExpression>().GetValue());
                    }
                    oss << ")";
                    return oss.str();
                }
                default:
                    return "";
            }
        }

        case ExpressionClass::BOUND_CONJUNCTION: {
            const auto &conj = expr.Cast<BoundConjunctionExpression>();
            const bool is_or = expr.GetExpressionType() == ExpressionType::CONJUNCTION_OR;
            std::ostringstream oss;
            bool first = true;
            for (const auto &child : conj.GetChildren()) {
                std::string child_sql = FilterExpressionToSql(col_name, *child);
                if (child_sql.empty()) {
                    if (is_or) {
                        return ""; // dropping an OR branch would lose rows
                    }
                    continue;
                }
                if (!first) oss << (is_or ? " OR " : " AND ");
                oss << "(" << child_sql << ")";
                first = false;
            }
            return oss.str();
        }

        case ExpressionClass::BOUND_FUNCTION: {
            // LIKE (~~) and ILIKE (~~*) only. The 3-arg like_escape/ilike_escape
            // variants are not pushed down: the escape character cannot be
            // forwarded reliably.
            const auto &func_expr = expr.Cast<BoundFunctionExpression>();
            const std::string &fname = func_expr.Function().GetName().GetIdentifierName();
            bool is_like  = (fname == "~~");
            bool is_ilike = (fname == "~~*");
            const auto &children = func_expr.GetChildren();
            if ((is_like || is_ilike) && children.size() >= 2 &&
                ExpressionFilter::IsSimpleFilterColumnRef(*children[0]) &&
                children[1]->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
                const auto &const_expr = children[1]->Cast<BoundConstantExpression>();
                std::string keyword = is_ilike ? "ILIKE" : "LIKE";
                return col + " " + keyword + " " + EscapeStringLiteral(const_expr.GetValue().ToString());
            }
            return "";
        }

        default:
            return ""; // unknown expression — skip
    }
}

// ---------------------------------------------------------------------------
// SnowflakeQualifiedRef
// ---------------------------------------------------------------------------

std::string KeboolaSqlGenerator::SnowflakeQualifiedRef(const KeboolaTableInfo &table) {
    // Preferred: use the bucket's full Snowflake path captured during catalog
    // discovery.  Critical for linked buckets, which live in the source
    // project's database and don't materialize as a schema in the workspace's
    // local DB.
    if (!table.sf_database.empty() && !table.sf_schema.empty()) {
        return EscapeIdentifier(table.sf_database) + "." +
               EscapeIdentifier(table.sf_schema) + "." +
               EscapeIdentifier(table.name);
    }

    // Fallback: legacy id-split path.  Splits "in.c-crm.contacts" into
    // schema="in.c-crm", table="contacts".  Works for own buckets in the
    // workspace's local DB; will fail on linked buckets (whose schema
    // doesn't exist locally) — but in that case sf_database/sf_schema should
    // have been populated and we wouldn't reach here.
    const std::string &table_id = table.id;
    auto last_dot = table_id.rfind('.');
    if (last_dot == std::string::npos) {
        return EscapeIdentifier(table_id);
    }
    return EscapeIdentifier(table_id.substr(0, last_dot)) + "." +
           EscapeIdentifier(table_id.substr(last_dot + 1));
}

// ---------------------------------------------------------------------------
// BuildSelectSql
// ---------------------------------------------------------------------------

std::string KeboolaSqlGenerator::BuildSelectSql(
        const KeboolaTableInfo &table,
        const std::vector<std::string> &columns,
        const TableFilterSet *filters,
        int64_t limit,
        const std::vector<std::string> &filter_column_names) {

    std::ostringstream sql;

    // SELECT clause
    sql << "SELECT ";
    if (columns.empty()) {
        sql << "*";
    } else {
        for (size_t i = 0; i < columns.size(); i++) {
            if (i > 0) sql << ", ";
            sql << EscapeIdentifier(columns[i]);
        }
    }

    sql << " FROM " << SnowflakeQualifiedRef(table);

    // WHERE clause from pushed-down filters.
    const std::vector<std::string> &filter_cols =
        filter_column_names.empty() ? columns : filter_column_names;
    if (filters && filters->HasFilters()) {
        std::vector<std::string> conditions;
        for (const auto &entry : *filters) {
            idx_t col_idx = entry.GetIndex().GetIndexUnsafe();
            const TableFilter &tf = entry.Filter();
            if (col_idx >= filter_cols.size() || filter_cols[col_idx].empty()) continue;
            std::string cond = FilterToSql(filter_cols[col_idx], tf);
            if (!cond.empty()) conditions.push_back(cond);
        }
        if (!conditions.empty()) {
            sql << " WHERE ";
            for (size_t i = 0; i < conditions.size(); i++) {
                if (i > 0) sql << " AND ";
                sql << "(" << conditions[i] << ")";
            }
        }
    }

    // LIMIT clause
    if (limit > 0) {
        sql << " LIMIT " << limit;
    }

    return sql.str();
}

} // namespace duckdb
