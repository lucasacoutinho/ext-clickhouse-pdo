#include "php_pdo_clickhouse.h"

/* ext-clickhouse type conversion functions */
#include "src/column_convert.h"
#include "clickhouse/exceptions.h"
#include "clickhouse/base/output.h"
#include "clickhouse/columns/array.h"
#include "clickhouse/columns/map.h"
#include "clickhouse/columns/nullable.h"
#include "clickhouse/columns/string.h"
#include "clickhouse/columns/tuple.h"

#include <new>
#include <algorithm>
#include <cctype>
#include <cstring>
#include <string>

class clickhouse_result_budget final : public clickhouse::OutputStream
{
  public:
    explicit clickhouse_result_budget(size_t limit) : remaining_(limit) {}

    bool consume(size_t bytes)
    {
        if (exceeded_ || bytes > remaining_) {
            exceeded_ = true;
            return false;
        }
        remaining_ -= bytes;
        return true;
    }

    bool exceeded() const
    {
        return exceeded_;
    }

    void consume_column(const clickhouse::ColumnRef &column)
    {
        column->SavePrefix(this);
        consume_body(column);
    }

  protected:
    size_t DoWrite(const void *, size_t bytes) override
    {
        consume(bytes);
        return bytes;
    }

  private:
    static bool contains_nothing(const clickhouse::TypeRef &type)
    {
        using namespace clickhouse;
        switch (type->GetCode()) {
        case Type::Void:
            return true;
        case Type::Nullable:
            return contains_nothing(type->As<NullableType>()->GetNestedType());
        case Type::Array:
            return contains_nothing(type->As<ArrayType>()->GetItemType());
        case Type::Tuple:
            for (const auto &item : type->As<TupleType>()->GetTupleType()) {
                if (contains_nothing(item)) {
                    return true;
                }
            }
            return false;
        case Type::Map:
            return contains_nothing(type->As<MapType>()->GetKeyType()) ||
                   contains_nothing(type->As<MapType>()->GetValueType());
        default:
            return false;
        }
    }

    void consume_body(const clickhouse::ColumnRef &column)
    {
        using namespace clickhouse;
        if (exceeded_) {
            return;
        }
        switch (column->Type()->GetCode()) {
        case Type::Void:
            // Nothing reads one byte per row, but upstream does not implement SaveBody.
            consume(column->Size());
            break;
        case Type::String: {
            // Count each length prefix and payload without writing them to a dummy stream.
            const auto *strings = static_cast<const ColumnString *>(column.get());
            const size_t rows = strings->Size();
            for (size_t row = 0; row < rows; ++row) {
                const size_t bytes = strings->At(row).size();
                size_t prefix = 1;
                for (size_t n = bytes; n >= 128; n >>= 7) {
                    ++prefix;
                }
                if (!consume(prefix) || !consume(bytes)) {
                    return;
                }
            }
            break;
        }
        case Type::Nullable: {
            const auto nullable = column->As<ColumnNullable>();
            nullable->Nulls()->SaveBody(this);
            consume_body(nullable->Nested());
            break;
        }
        case Type::Array: {
            const auto array = column->As<ColumnArray>();
            array->GetOffsets()->SaveBody(this);
            if (array->GetData()->Size() > 0) {
                consume_body(array->GetData());
            }
            break;
        }
        case Type::Tuple: {
            const auto tuple = column->As<ColumnTuple>();
            for (size_t i = 0; i < tuple->TupleSize() && !exceeded_; ++i) {
                consume_body((*tuple)[i]);
            }
            break;
        }
        case Type::Map:
            if (contains_nothing(column->Type())) {
                const auto map = column->As<ColumnMap>();
                for (size_t row = 0; row < map->Size() && !exceeded_; ++row) {
                    if (consume(sizeof(uint64_t))) {
                        const auto entries = map->GetAsColumn(row);
                        if (entries->Size() > 0) {
                            consume_body(entries);
                        }
                    }
                }
                break;
            }
            [[fallthrough]];
        default:
            column->SaveBody(this);
            break;
        }
    }

    size_t remaining_;
    bool exceeded_ = false;
};

struct clickhouse_bound_param_state
{
    enum pdo_param_type original_type;
    zval original_parameter;
    bool has_original;
    bool has_original_parameter;
};

static clickhouse_bound_param_state *clickhouse_param_state(struct pdo_bound_param_data *param)
{
    auto *state = static_cast<clickhouse_bound_param_state *>(param->driver_data);
    if (!state) {
        state = static_cast<clickhouse_bound_param_state *>(
            ecalloc(1, sizeof(clickhouse_bound_param_state)));
        param->driver_data = state;
    }
    return state;
}

static enum pdo_param_type clickhouse_param_type_with_base(enum pdo_param_type original,
                                                           enum pdo_param_type base)
{
    return static_cast<enum pdo_param_type>((original & PDO_PARAM_INPUT_OUTPUT) | base);
}

static std::string clickhouse_normalize_param_string(zval *value)
{
    std::string normalized(Z_STRVAL_P(value), Z_STRLEN_P(value));
    size_t begin = 0;
    size_t end = normalized.size();

    while (begin < end && std::isspace(static_cast<unsigned char>(normalized[begin]))) {
        begin++;
    }
    while (end > begin && std::isspace(static_cast<unsigned char>(normalized[end - 1]))) {
        end--;
    }

    normalized = normalized.substr(begin, end - begin);
    std::transform(normalized.begin(), normalized.end(), normalized.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return normalized;
}

static bool clickhouse_zero_number_param_string(const std::string &value)
{
    size_t pos = 0;
    bool seen_digit = false;
    bool seen_dot = false;

    if (value.empty()) {
        return false;
    }
    if (value[pos] == '+' || value[pos] == '-') {
        pos++;
        if (pos == value.size()) {
            return false;
        }
    }

    for (; pos < value.size(); ++pos) {
        char c = value[pos];
        if (c == '.') {
            if (seen_dot) {
                return false;
            }
            seen_dot = true;
            continue;
        }
        if (c < '0' || c > '9') {
            return false;
        }
        seen_digit = true;
        if (c != '0') {
            return false;
        }
    }

    return seen_digit;
}

static bool clickhouse_bool_param_string_truthy(zval *value)
{
    std::string normalized = clickhouse_normalize_param_string(value);
    return !(normalized.empty() || normalized == "false" || normalized == "no" ||
             normalized == "off" || clickhouse_zero_number_param_string(normalized));
}

static void clickhouse_restore_param_state(struct pdo_bound_param_data *param,
                                           clickhouse_bound_param_state *state)
{
    if (!state) {
        return;
    }
    if (state->has_original) {
        param->param_type = state->original_type;
        state->has_original = false;
    }
    if (state->has_original_parameter) {
        zval_ptr_dtor(&param->parameter);
        ZVAL_COPY(&param->parameter, &state->original_parameter);
        zval_ptr_dtor(&state->original_parameter);
        state->has_original_parameter = false;
    }
}

static void clickhouse_stmt_set_column_count(pdo_stmt_t *stmt, int column_count)
{
#if PHP_VERSION_ID < 80000
    if (stmt->columns && stmt->column_count != column_count) {
        for (int i = 0; i < stmt->column_count; ++i) {
            if (stmt->columns[i].name) {
                zend_string_release(stmt->columns[i].name);
            }
        }
        efree(stmt->columns);
        stmt->columns = nullptr;
    }
    stmt->column_count = column_count;
#else
    php_pdo_stmt_set_column_count(stmt, column_count);
#endif
}

static void clickhouse_stmt_clear_results(pdo_stmt_t *stmt)
{
    auto *S = static_cast<pdo_clickhouse_stmt *>(stmt->driver_data);
    S->blocks.clear();
    S->col_names.clear();
    S->col_type_names.clear();
    S->total_rows = 0;
    S->current_block = 0;
    S->rows_fetched_in_block = 0;
    stmt->row_count = 0;
    clickhouse_stmt_set_column_count(stmt, 0);
    // Ask PDO to describe the new header even if the user calls getColumnMeta()
    // before the first fetch on a re-executed statement.
    stmt->executed = 0;
}

static void clickhouse_stmt_finish(pdo_stmt_t *stmt)
{
    auto *S = static_cast<pdo_clickhouse_stmt *>(stmt->driver_data);
    S->H->active_stmt = nullptr;
    S->active = false;
    S->stats = S->H->stats;
    stmt->row_count =
        pdo_clickhouse_row_count(S->col_names.empty() ? S->stats.written_rows : S->total_rows);
}

static bool clickhouse_stmt_cancel(pdo_stmt_t *stmt)
{
    auto *S = static_cast<pdo_clickhouse_stmt *>(stmt->driver_data);
    if (!S->active) {
        return true;
    }

    /* NextBlock resets the native state on failure. Cancel drains any pending response. */
    if (S->H->client->IsSelecting()) {
        try {
            S->H->client->Cancel();
        } catch (const std::exception &e) {
            clickhouse_stmt_finish(stmt);
            pdo_clickhouse_exception(stmt->dbh, stmt, e);
            return false;
        }
    }
    clickhouse_stmt_finish(stmt);
    return true;
}

static int clickhouse_stmt_dtor(pdo_stmt_t *stmt)
{
    auto *S = static_cast<pdo_clickhouse_stmt *>(stmt->driver_data);
    if (S) {
        clickhouse_stmt_cancel(stmt);
        S->~pdo_clickhouse_stmt();
        efree(S);
        stmt->driver_data = nullptr;
    }
    return 1;
}

/* A header with no rows still describes the result, including an empty SELECT. */
static bool clickhouse_stmt_next_block(pdo_stmt_t *stmt, clickhouse_result_budget *budget)
{
    auto *S = static_cast<pdo_clickhouse_stmt *>(stmt->driver_data);
    auto block = S->H->client->NextBlock();
    if (!block) {
        clickhouse_stmt_finish(stmt);
        return false;
    }

    const size_t columns = block->GetColumnCount();
    if (S->col_names.empty()) {
        for (size_t c = 0; c < columns; ++c) {
            const auto &name = block->GetColumnName(c);
            const auto type_name = (*block)[c]->Type()->GetName();
            if (budget && (!budget->consume(name.size()) || !budget->consume(type_name.size()))) {
                throw clickhouse::ValidationError("ClickHouse result exceeds max_buffered_bytes");
            }
            S->col_names.push_back(name);
            S->col_type_names.push_back(type_name);
        }
        clickhouse_stmt_set_column_count(stmt, static_cast<int>(columns));
    }

    const size_t rows = block->GetRowCount();
    if (!rows) {
        return true;
    }
    if (budget) {
        const size_t limit = S->H->max_buffered_rows;
        if (rows > limit || S->total_rows > limit - rows) {
            throw clickhouse::ValidationError("ClickHouse result exceeds max_buffered_rows");
        }
        S->total_rows += rows;
    }
    pdo_clickhouse_result_block stored{rows, {}};
    stored.columns.reserve(columns);
    for (size_t c = 0; c < columns; ++c) {
        stored.columns.push_back((*block)[c]);
        if (budget) {
            budget->consume_column(stored.columns.back());
            if (budget->exceeded()) {
                throw clickhouse::ValidationError("ClickHouse result exceeds max_buffered_bytes");
            }
        }
    }
    S->blocks.push_back(std::move(stored));
    return true;
}

static int clickhouse_stmt_execute(pdo_stmt_t *stmt)
{
    auto *S = static_cast<pdo_clickhouse_stmt *>(stmt->driver_data);
    auto *H = S->H;

    pdo_clickhouse_clear_error(stmt->dbh, stmt);
    const bool closed = clickhouse_stmt_cancel(stmt);
    clickhouse_stmt_clear_results(stmt);
    if (!closed || !pdo_clickhouse_ready(stmt->dbh, stmt)) {
        return 0;
    }

    /* Use the active query string (PDO may have rewritten placeholders) */
#if PHP_VERSION_ID < 80100
    const char *sql = stmt->active_query_string ? stmt->active_query_string : stmt->query_string;
    size_t sql_len =
        stmt->active_query_string ? stmt->active_query_stringlen : stmt->query_stringlen;
#else
    const char *sql = stmt->active_query_string ? ZSTR_VAL(stmt->active_query_string)
                                                : ZSTR_VAL(stmt->query_string);
    size_t sql_len = stmt->active_query_string ? ZSTR_LEN(stmt->active_query_string)
                                               : ZSTR_LEN(stmt->query_string);
#endif

    try {
        H->stats.reset(S->query_id ? *S->query_id : H->query_id);
        clickhouse::Query query(std::string(sql, sql_len), H->stats.query_id);
        H->stats.attach(query);
        H->client->BeginExecute(query);
        H->active_stmt = S;
        S->active = true;

        if (S->streaming) {
            clickhouse_stmt_next_block(stmt, nullptr);
        } else {
            clickhouse_result_budget budget(H->max_buffered_bytes);
            while (clickhouse_stmt_next_block(stmt, &budget)) {
            }
        }
        return 1;
    } catch (const std::exception &e) {
        clickhouse_stmt_cancel(stmt);
        clickhouse_stmt_clear_results(stmt);
        S->stats = H->stats;
        pdo_clickhouse_exception(stmt->dbh, stmt, e);
        return 0;
    }
}

static int clickhouse_stmt_fetch(pdo_stmt_t *stmt, enum pdo_fetch_orientation ori, zend_long offset)
{
    auto *S = static_cast<pdo_clickhouse_stmt *>(stmt->driver_data);

    if (ori != PDO_FETCH_ORI_NEXT) {
        return 0;
    }
    if (S->streaming) {
        if (!S->active) {
            return 0;
        }
        if (!S->blocks.empty() && S->rows_fetched_in_block == S->blocks.front().rows) {
            S->blocks.clear();
            S->rows_fetched_in_block = 0;
        }
        try {
            while (S->blocks.empty()) {
                if (!clickhouse_stmt_next_block(stmt, nullptr)) {
                    return 0;
                }
            }
        } catch (const std::exception &e) {
            clickhouse_stmt_cancel(stmt);
            pdo_clickhouse_exception(stmt->dbh, stmt, e);
            return 0;
        }
        if (S->total_rows < static_cast<size_t>(ZEND_LONG_MAX)) {
            ++S->total_rows;
        }
    } else {
        if (S->current_block >= S->blocks.size()) {
            return 0;
        }
        if (S->rows_fetched_in_block == S->blocks[S->current_block].rows) {
            ++S->current_block;
            S->rows_fetched_in_block = 0;
            if (S->current_block == S->blocks.size()) {
                return 0;
            }
        }
    }

    ++S->rows_fetched_in_block;
    return 1;
}

static int clickhouse_stmt_describe(pdo_stmt_t *stmt, int colno)
{
    auto *S = static_cast<pdo_clickhouse_stmt *>(stmt->driver_data);

    if (colno < 0 || static_cast<size_t>(colno) >= S->col_names.size())
        return 0;

    stmt->columns[colno].name =
        zend_string_init(S->col_names[colno].c_str(), S->col_names[colno].size(), 0);
    stmt->columns[colno].maxlen = SIZE_MAX;
    stmt->columns[colno].precision = 0;
#if PHP_VERSION_ID < 80100
    stmt->columns[colno].param_type = PDO_PARAM_STR;
#endif

    return 1;
}

static int clickhouse_stmt_read_col_zval(pdo_stmt_t *stmt, int colno, zval *result)
{
    auto *S = static_cast<pdo_clickhouse_stmt *>(stmt->driver_data);

    if (S->rows_fetched_in_block == 0 || S->current_block >= S->blocks.size() || colno < 0)
        return 0;

    const auto &block = S->blocks[S->current_block];

    if (static_cast<size_t>(colno) >= block.columns.size())
        return 0;

    ZVAL_NULL(result);
    try {
        php_clickhouse_column_to_zval(block.columns[static_cast<size_t>(colno)],
                                      S->rows_fetched_in_block - 1, result);
        if (!EG(exception)) {
            return 1;
        }
        clickhouse_stmt_cancel(stmt);
    } catch (const std::exception &e) {
        clickhouse_stmt_cancel(stmt);
        pdo_clickhouse_exception(stmt->dbh, stmt, e);
    }
    zval_ptr_dtor(result);
    ZVAL_NULL(result);
    return 0;
}

#if PHP_VERSION_ID < 80100
static int clickhouse_stmt_get_col(pdo_stmt_t *stmt, int colno, char **ptr, size_t *len,
                                   int *caller_frees)
{
    zval result;
    ZVAL_UNDEF(&result);

    if (!clickhouse_stmt_read_col_zval(stmt, colno, &result)) {
        return 0;
    }

    if (Z_TYPE(result) == IS_NULL) {
        *ptr = nullptr;
        *len = 0;
        *caller_frees = 0;
        return 1;
    }

    if (Z_TYPE(result) == IS_ARRAY) {
        zval_ptr_dtor(&result);
        clickhouse_stmt_cancel(stmt);
        pdo_clickhouse_error(stmt->dbh, stmt, -1,
                             "Complex ClickHouse values require PHP 8.1 or newer PDO fetch "
                             "support; PHP 7.4 and 8.0 cannot return arrays from PDO drivers",
                             "HY000");
        return 0;
    }

    convert_to_string(&result);
    *len = Z_STRLEN(result);
    *ptr = static_cast<char *>(emalloc(*len + 1));
    memcpy(*ptr, Z_STRVAL(result), *len);
    (*ptr)[*len] = '\0';
    *caller_frees = 1;
    zval_ptr_dtor(&result);
    return 1;
}
#else
static int clickhouse_stmt_get_col(pdo_stmt_t *stmt, int colno, zval *result,
                                   enum pdo_param_type *type)
{
    return clickhouse_stmt_read_col_zval(stmt, colno, result);
}
#endif

static int clickhouse_stmt_param_hook(pdo_stmt_t *stmt, struct pdo_bound_param_data *param,
                                      enum pdo_param_event event_type)
{
    if (event_type == PDO_PARAM_EVT_ALLOC) {
        clickhouse_param_state(param);
        return 1;
    }

    if (event_type == PDO_PARAM_EVT_FREE) {
        if (param->driver_data) {
            clickhouse_restore_param_state(
                param, static_cast<clickhouse_bound_param_state *>(param->driver_data));
            efree(param->driver_data);
            param->driver_data = nullptr;
        }
        return 1;
    }

    if (event_type == PDO_PARAM_EVT_EXEC_PRE) {
        auto *state = clickhouse_param_state(param);
        clickhouse_restore_param_state(param, state);
        state->original_type = param->param_type;
        state->has_original = true;

        zval *parameter = &param->parameter;
        ZVAL_DEREF(parameter);

        if (Z_TYPE_P(parameter) == IS_NULL) {
            param->param_type = clickhouse_param_type_with_base(param->param_type, PDO_PARAM_NULL);
            return 1;
        }

        if (PDO_PARAM_TYPE(param->param_type) == PDO_PARAM_BOOL &&
            Z_TYPE_P(parameter) == IS_STRING) {
            bool truthy = clickhouse_bool_param_string_truthy(parameter);
            ZVAL_COPY(&state->original_parameter, &param->parameter);
            state->has_original_parameter = true;
            zval_ptr_dtor(&param->parameter);
            ZVAL_BOOL(&param->parameter, truthy);
            return 1;
        }

        if (PDO_PARAM_TYPE(param->param_type) == PDO_PARAM_STR) {
            switch (Z_TYPE_P(parameter)) {
            case IS_TRUE:
            case IS_FALSE:
                param->param_type =
                    clickhouse_param_type_with_base(param->param_type, PDO_PARAM_BOOL);
                break;
            case IS_LONG:
                param->param_type =
                    clickhouse_param_type_with_base(param->param_type, PDO_PARAM_INT);
                break;
            default:
                break;
            }
        }
    } else if (event_type == PDO_PARAM_EVT_EXEC_POST) {
        clickhouse_restore_param_state(
            param, static_cast<clickhouse_bound_param_state *>(param->driver_data));
    }

    return 1;
}

static int clickhouse_stmt_get_attribute(pdo_stmt_t *stmt, zend_long attr, zval *val)
{
    auto *S = static_cast<pdo_clickhouse_stmt *>(stmt->driver_data);
    switch (attr) {
    case PDO_CLICKHOUSE_ATTR_STREAMING:
        ZVAL_BOOL(val, S->streaming);
        return 1;
    case PDO_CLICKHOUSE_ATTR_QUERY_ID: {
        const auto &id = S->query_id ? *S->query_id : S->H->query_id;
        ZVAL_STRINGL(val, id.data(), id.size());
        return 1;
    }
    case PDO_CLICKHOUSE_ATTR_QUERY_STATS:
        (S->active ? S->H->stats : S->stats).to_zval(val);
        return 1;
    default:
        return 0;
    }
}

static int clickhouse_stmt_get_column_meta(pdo_stmt_t *stmt, zend_long colno, zval *return_value)
{
    auto *S = static_cast<pdo_clickhouse_stmt *>(stmt->driver_data);

    if (colno < 0 || static_cast<size_t>(colno) >= S->col_type_names.size())
        return FAILURE;

    array_init(return_value);
    add_assoc_string(return_value, "native_type",
                     const_cast<char *>(S->col_type_names[colno].c_str()));
    add_assoc_string(return_value, "driver:decl_type",
                     const_cast<char *>(S->col_type_names[colno].c_str()));
    add_assoc_string(return_value, "name", const_cast<char *>(S->col_names[colno].c_str()));

    return SUCCESS;
}

static int clickhouse_stmt_cursor_closer(pdo_stmt_t *stmt)
{
    auto *S = static_cast<pdo_clickhouse_stmt *>(stmt->driver_data);
    const bool closed = clickhouse_stmt_cancel(stmt);
    S->blocks.clear();
    S->col_names.clear();
    S->col_type_names.clear();
    S->total_rows = 0;
    S->current_block = 0;
    S->rows_fetched_in_block = 0;
    return closed ? 1 : 0;
}

const struct pdo_stmt_methods clickhouse_stmt_methods = {
    clickhouse_stmt_dtor,
    clickhouse_stmt_execute,
    clickhouse_stmt_fetch,
    clickhouse_stmt_describe,
    clickhouse_stmt_get_col,
    clickhouse_stmt_param_hook,
    NULL, /* set_attribute */
    clickhouse_stmt_get_attribute,
    clickhouse_stmt_get_column_meta,
    NULL, /* next_rowset */
    clickhouse_stmt_cursor_closer,
};
