#ifndef REFRESH_HPP
#define REFRESH_HPP

#pragma once

#include "duckdb.hpp"
#include "core/openivm_constants.hpp"

namespace duckdb {

string TransactionalRefreshQuery(ClientContext &context, const FunctionParameters &parameters);
string RefreshPipelineQuery(ClientContext &context, const FunctionParameters &parameters);
// SET openivm_internal_refresh_collation = id toggles a transactional refresh program's collation switch (a SET
// is the one statement it can run between others that returns no rows and runs code).
constexpr const char *REFRESH_COLLATION_SETTING = "openivm_internal_refresh_collation";
void RefreshCollationSetting(ClientContext &context, SetScope scope, Value &parameter);
// SET openivm_internal_refresh_attachments = id, a transactional refresh program's first statement, starts its use of
// the attachments it was compiled against (QueryAttachmentUses::StartProgram).
constexpr const char *REFRESH_ATTACHMENTS_SETTING = "openivm_internal_refresh_attachments";
void RefreshAttachmentsSetting(ClientContext &context, SetScope scope, Value &parameter);

} // namespace duckdb

#endif // REFRESH_HPP
