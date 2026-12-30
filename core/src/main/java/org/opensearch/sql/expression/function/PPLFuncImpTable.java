/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.expression.function;

import static org.apache.calcite.sql.SqlJsonConstructorNullClause.NULL_ON_NULL;
import static org.opensearch.sql.calcite.utils.OpenSearchTypeFactory.TYPE_FACTORY;
import static org.opensearch.sql.calcite.utils.OpenSearchTypeFactory.getLegacyTypeName;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.ABS;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.ACOS;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.ADD;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.ADDDATE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.ADDFUNCTION;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.ADDTIME;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.AND;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.ARRAY;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.ARRAY_COMPACT;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.ARRAY_LENGTH;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.ARRAY_SLICE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.ASCII;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.ASIN;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.ATAN;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.ATAN2;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.AUTO;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.AVG;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.CBRT;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.CEIL;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.CEILING;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.CIDRMATCH;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.COALESCE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.CONCAT;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.CONCAT_WS;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.CONV;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.CONVERT_TZ;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.COS;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.COSH;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.COT;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.COUNT;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.CRC32;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.CTIME;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.CURDATE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.CURRENT_DATE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.CURRENT_TIME;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.CURRENT_TIMESTAMP;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.CURTIME;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.DATE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.DATEDIFF;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.DATETIME;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.DATE_ADD;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.DATE_FORMAT;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.DATE_SUB;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.DAY;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.DAYNAME;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.DAYOFMONTH;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.DAYOFWEEK;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.DAYOFYEAR;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.DAY_OF_MONTH;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.DAY_OF_WEEK;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.DAY_OF_YEAR;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.DEGREES;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.DISTINCT_COUNT_APPROX;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.DIVIDE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.DIVIDEFUNCTION;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.DUR2SEC;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.E;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.EARLIEST;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.EQUAL;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.EXISTS;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.EXP;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.EXPM1;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.EXTRACT;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.FILTER;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.FIRST;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.FLOOR;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.FORALL;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.FOREACH_JSON_ARRAY;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.FOREACH_PAIR_COLLECTION;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.FOREACH_STATE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.FROM_DAYS;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.FROM_UNIXTIME;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.GET_FORMAT;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.GREATER;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.GTE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.HOUR;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.HOUR_OF_DAY;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.IF;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.IFNULL;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.ILIKE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.INTERNAL_GROK;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.INTERNAL_ITEM;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.INTERNAL_PARSE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.INTERNAL_PATTERN;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.INTERNAL_PATTERN_PARSER;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.INTERNAL_REGEXP_REPLACE_5;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.INTERNAL_REGEXP_REPLACE_PG_4;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.INTERNAL_TRANSLATE3;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.ISNULL;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.IS_BLANK;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.IS_EMPTY;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.IS_NOT_NULL;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.IS_NULL;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.IS_PRESENT;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.JSON;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.JSON_APPEND;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.JSON_ARRAY;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.JSON_ARRAY_LENGTH;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.JSON_DELETE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.JSON_EXTEND;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.JSON_EXTRACT;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.JSON_EXTRACT_ALL;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.JSON_KEYS;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.JSON_OBJECT;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.JSON_SET;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.JSON_VALID;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.LAST;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.LAST_DAY;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.LATEST;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.LEFT;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.LENGTH;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.LESS;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.LIKE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.LIST;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.LN;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.LOCALTIME;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.LOCALTIMESTAMP;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.LOCATE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.LOG;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.LOG10;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.LOG2;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.LOWER;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.LTE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.LTRIM;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MAKEDATE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MAKETIME;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MAP_APPEND;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MAP_CONCAT;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MAP_REMOVE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MATCH;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MATCHPHRASE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MATCHPHRASEQUERY;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MATCHQUERY;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MATCH_BOOL_PREFIX;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MATCH_PHRASE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MATCH_PHRASE_PREFIX;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MATCH_QUERY;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MAX;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MD5;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MEDIAN;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MEMK;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MICROSECOND;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MIN;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MINSPAN_BUCKET;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MINUTE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MINUTE_OF_DAY;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MINUTE_OF_HOUR;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MKTIME;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MOD;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MODULUS;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MODULUSFUNCTION;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MONTH;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MONTHNAME;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MONTH_OF_YEAR;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MSTIME;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MULTIMATCH;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MULTIMATCHQUERY;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MULTIPLY;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MULTIPLYFUNCTION;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MULTI_MATCH;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MVAPPEND;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MVDEDUP;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MVFIND;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MVINDEX;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MVJOIN;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MVMAP;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.MVZIP;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.NOT;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.NOTEQUAL;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.NOW;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.NULLIF;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.NUM;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.OR;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.PERCENTILE_APPROX;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.PERIOD_ADD;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.PERIOD_DIFF;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.PI;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.POSITION;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.POW;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.POWER;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.QUARTER;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.QUERY;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.QUERY_STRING;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.RADIANS;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.RAND;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.RANGE_BUCKET;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.REDUCE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.REGEXP;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.REGEXP_MATCH;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.REPLACE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.REVERSE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.REX_EXTRACT;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.REX_EXTRACT_MULTI;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.REX_OFFSET;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.RIGHT;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.RINT;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.RMCOMMA;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.RMUNIT;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.ROUND;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.RTRIM;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SCALAR_MAX;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SCALAR_MIN;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SECOND;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SECOND_OF_MINUTE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SEC_TO_TIME;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SHA1;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SHA2;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SIGN;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SIGNUM;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SIMPLE_QUERY_STRING;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SIN;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SINH;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SPAN;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SPAN_BUCKET;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SPLIT;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SQRT;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.STDDEV_POP;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.STDDEV_SAMP;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.STRCMP;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.STRFTIME;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.STR_TO_DATE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SUBDATE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SUBSTR;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SUBSTRING;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SUBTIME;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SUBTRACT;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SUBTRACTFUNCTION;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SUM;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.SYSDATE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.TAKE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.TAN;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.TIME;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.TIMEDIFF;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.TIMESTAMP;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.TIMESTAMPADD;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.TIMESTAMPDIFF;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.TIME_FORMAT;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.TIME_TO_SEC;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.TONUMBER;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.TOSTRING;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.TO_DAYS;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.TO_SECONDS;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.TRANSFORM;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.TRIM;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.TRUNCATE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.TYPEOF;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.UNIX_TIMESTAMP;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.UPPER;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.UTC_DATE;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.UTC_TIME;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.UTC_TIMESTAMP;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.VALUES;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.VARPOP;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.VARSAMP;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.WEEK;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.WEEKDAY;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.WEEKOFYEAR;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.WEEK_OF_YEAR;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.WIDTH_BUCKET;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.WILDCARDQUERY;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.WILDCARD_QUERY;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.XOR;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.YEAR;
import static org.opensearch.sql.expression.function.BuiltinFunctionName.YEARWEEK;

import com.google.common.collect.ImmutableMap;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexLambda;
import org.apache.calcite.rex.RexLambdaRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.sql.SqlAggFunction;
import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.SqlFunctionCategory;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.fun.SqlTrimFunction.Flag;
import org.apache.calcite.sql.type.CompositeOperandTypeChecker;
import org.apache.calcite.sql.type.FamilyOperandTypeChecker;
import org.apache.calcite.sql.type.ImplicitCastOperandTypeChecker;
import org.apache.calcite.sql.type.OperandTypes;
import org.apache.calcite.sql.type.ReturnTypes;
import org.apache.calcite.sql.type.SameOperandTypeChecker;
import org.apache.calcite.sql.type.SqlOperandTypeChecker;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.sql.validate.SqlUserDefinedAggFunction;
import org.apache.calcite.sql.validate.SqlUserDefinedFunction;
import org.apache.calcite.tools.RelBuilder;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.sql.calcite.CalcitePlanContext;
import org.opensearch.sql.calcite.utils.PPLOperandTypes;
import org.opensearch.sql.calcite.utils.PlanUtils;
import org.opensearch.sql.calcite.utils.UserDefinedFunctionUtils;
import org.opensearch.sql.exception.ExpressionEvaluationException;
import org.opensearch.sql.executor.QueryType;
import org.opensearch.sql.expression.function.CollectionUDF.MVIndexFunctionImp;

public class PPLFuncImpTable {
  private static final Logger logger = LogManager.getLogger(PPLFuncImpTable.class);

  /** A lambda function interface which could apply parameters to get AggCall. */
  @FunctionalInterface
  public interface AggHandler {
    RelBuilder.AggCall apply(
        boolean distinct, RexNode field, List<RexNode> argList, CalcitePlanContext context);
  }

  public interface FunctionImp {
    RelDataType ANY_TYPE = TYPE_FACTORY.createSqlType(SqlTypeName.ANY);

    RexNode resolve(RexBuilder builder, RexNode... args);
  }

  public interface FunctionImp1 extends FunctionImp {
    RexNode resolve(RexBuilder builder, RexNode arg1);

    @Override
    default RexNode resolve(RexBuilder builder, RexNode... args) {
      if (args.length != 1) {
        throw new IllegalArgumentException("This function requires exactly 1 arguments");
      }
      return resolve(builder, args[0]);
    }
  }

  public interface FunctionImp2 extends FunctionImp {
    RexNode resolve(RexBuilder builder, RexNode arg1, RexNode arg2);

    @Override
    default RexNode resolve(RexBuilder builder, RexNode... args) {
      if (args.length != 2) {
        throw new IllegalArgumentException("This function requires exactly 2 arguments");
      }
      return resolve(builder, args[0], args[1]);
    }
  }

  public interface FunctionImp3 extends FunctionImp {
    RexNode resolve(RexBuilder builder, RexNode arg1, RexNode arg2, RexNode arg3);

    @Override
    default RexNode resolve(RexBuilder builder, RexNode... args) {
      if (args.length != 3) {
        throw new IllegalArgumentException("This function requires exactly 3 arguments");
      }
      return resolve(builder, args[0], args[1], args[2]);
    }
  }

  /** The singleton instance. */
  public static final PPLFuncImpTable INSTANCE;

  static {
    final Builder builder = new Builder();
    builder.populate();
    final AggBuilder aggBuilder = new AggBuilder();
    aggBuilder.populate();
    INSTANCE = new PPLFuncImpTable(builder, aggBuilder);
  }

  /**
   * The registry for built-in functions. Functions defined by the PPL specification, whose
   * implementations are independent of any specific data storage, should be registered here
   * internally.
   */
  private final ImmutableMap<BuiltinFunctionName, List<Pair<CalciteFuncSignature, FunctionImp>>>
      functionRegistry;

  /**
   * The external function registry. Functions whose implementations depend on a specific data
   * engine should be registered here. This reduces coupling between the core module and particular
   * storage backends.
   */
  private final Map<BuiltinFunctionName, List<Pair<CalciteFuncSignature, FunctionImp>>>
      externalFunctionRegistry;

  /**
   * The registry for built-in agg functions. Agg Functions defined by the PPL specification, whose
   * implementations are independent of any specific data storage, should be registered here
   * internally.
   */
  private final ImmutableMap<BuiltinFunctionName, Pair<CalciteFuncSignature, AggHandler>>
      aggFunctionRegistry;

  /**
   * The external agg function registry. Agg Functions whose implementations depend on a specific
   * data engine should be registered here. This reduces coupling between the core module and
   * particular storage backends.
   */
  private final Map<BuiltinFunctionName, Pair<CalciteFuncSignature, AggHandler>>
      aggExternalFunctionRegistry;

  private PPLFuncImpTable(Builder builder, AggBuilder aggBuilder) {
    final ImmutableMap.Builder<BuiltinFunctionName, List<Pair<CalciteFuncSignature, FunctionImp>>>
        mapBuilder = ImmutableMap.builder();
    builder.map.forEach((k, v) -> mapBuilder.put(k, List.copyOf(v)));
    this.functionRegistry = ImmutableMap.copyOf(mapBuilder.build());
    this.externalFunctionRegistry = new ConcurrentHashMap<>();

    final ImmutableMap.Builder<BuiltinFunctionName, Pair<CalciteFuncSignature, AggHandler>>
        aggMapBuilder = ImmutableMap.builder();
    aggBuilder.map.forEach(aggMapBuilder::put);
    this.aggFunctionRegistry = ImmutableMap.copyOf(aggMapBuilder.build());
    this.aggExternalFunctionRegistry = new ConcurrentHashMap<>();
  }

  /** Returns whether every known signature requires a numeric value at the given argument. */
  public boolean requiresNumericArgument(String functionName, int argumentIndex) {
    Optional<BuiltinFunctionName> builtin = BuiltinFunctionName.of(functionName);
    if (builtin.isEmpty()) {
      return false;
    }
    List<Pair<CalciteFuncSignature, FunctionImp>> implementations =
        new ArrayList<>(functionRegistry.getOrDefault(builtin.get(), List.of()));
    implementations.addAll(externalFunctionRegistry.getOrDefault(builtin.get(), List.of()));
    boolean foundArgument = false;
    for (Pair<CalciteFuncSignature, FunctionImp> implementation : implementations) {
      PPLTypeChecker checker = implementation.getKey().typeChecker();
      if (checker == null) {
        return false;
      }
      try {
        List<List<RelDataType>> signatures =
            checker.getParameterTypes().stream()
                .filter(parameters -> argumentIndex < parameters.size())
                .toList();
        if (signatures.isEmpty()) {
          return false;
        }
        foundArgument = true;
        List<RelDataType> acceptedTypes =
            signatures.stream().map(parameters -> parameters.get(argumentIndex)).toList();
        if (acceptedTypes.stream().allMatch(SqlTypeUtil::isNumeric)) {
          continue;
        }
        if (acceptedTypes.stream().anyMatch(type -> type.getSqlTypeName() != SqlTypeName.ANY)
            || !requiresNumericByValidation(checker, signatures, argumentIndex)) {
          return false;
        }
      } catch (RuntimeException e) {
        return false;
      }
    }
    return foundArgument;
  }

  private boolean requiresNumericByValidation(
      PPLTypeChecker checker, List<List<RelDataType>> signatures, int argumentIndex) {
    RelDataType numericType = TYPE_FACTORY.createSqlType(SqlTypeName.DOUBLE);
    RelDataType stringType = TYPE_FACTORY.createSqlType(SqlTypeName.VARCHAR);
    return signatures.stream()
        .anyMatch(
            signature -> {
              List<RelDataType> numericArguments =
                  new ArrayList<>(Collections.nCopies(signature.size(), numericType));
              if (!checker.checkOperandTypes(numericArguments)) {
                return false;
              }
              numericArguments.set(argumentIndex, stringType);
              return !checker.checkOperandTypes(numericArguments);
            });
  }

  /**
   * Register an operator from external services dynamically.
   *
   * @param functionName the name of the function, has to be defined in BuiltinFunctionName
   * @param operator a SqlOperator representing an externally implemented function
   */
  public void registerExternalOperator(BuiltinFunctionName functionName, SqlOperator operator) {
    PPLTypeChecker typeChecker =
        wrapSqlOperandTypeChecker(
            operator.getOperandTypeChecker(),
            functionName.name(),
            operator instanceof SqlUserDefinedFunction);
    CalciteFuncSignature signature = new CalciteFuncSignature(functionName.getName(), typeChecker);
    externalFunctionRegistry.put(
        functionName,
        List.of(
            Pair.of(signature, (FunctionImp) (builder, args) -> builder.makeCall(operator, args))));
  }

  /**
   * Register an external aggregate operator dynamically.
   *
   * @param functionName the name of the function, has to be defined in BuiltinFunctionName
   * @param aggFunction a SqlUserDefinedAggFunction representing the aggregate function
   *     implementation
   */
  public void registerExternalAggOperator(
      BuiltinFunctionName functionName, SqlUserDefinedAggFunction aggFunction) {
    PPLTypeChecker typeChecker =
        wrapSqlOperandTypeChecker(aggFunction.getOperandTypeChecker(), functionName.name(), true);
    CalciteFuncSignature signature = new CalciteFuncSignature(functionName.getName(), typeChecker);
    AggHandler handler =
        (distinct, field, argList, ctx) ->
            UserDefinedFunctionUtils.makeAggregateCall(
                aggFunction, List.of(field), argList, ctx.relBuilder);
    aggExternalFunctionRegistry.put(functionName, Pair.of(signature, handler));
  }

  public List<RexNode> validateAggFunctionSignature(
      BuiltinFunctionName functionName,
      RexNode field,
      List<RexNode> argList,
      RexBuilder rexBuilder) {
    var implementation = getImplementation(functionName);
    return validateFunctionArgs(implementation, functionName, field, argList, rexBuilder);
  }

  /**
   * Marker for "every element of this multi_value field", typed as the element. Only valid as the
   * argument of an aggregate in {@link #ELEMENT_AGGREGATES}; the analytics engine
   * (OpenSearchMultiValueAggregateRule) replaces it with per-row reductions.
   */
  static final SqlFunction MV_ELEMENTS =
      new SqlFunction(
          "MV_ELEMENTS",
          SqlKind.OTHER_FUNCTION,
          ReturnTypes.TO_COLLECTION_ELEMENT_FORCE_NULLABLE,
          null,
          OperandTypes.ARRAY,
          SqlFunctionCategory.USER_DEFINED_FUNCTION);

  private static final Set<BuiltinFunctionName> ELEMENT_AGGREGATES =
      Set.of(SUM, AVG, VARSAMP, VARPOP, STDDEV_SAMP, STDDEV_POP);

  private static boolean isNumericArray(RelDataType type) {
    return type.getSqlTypeName() == SqlTypeName.ARRAY
        && type.getComponentType() != null
        && SqlTypeUtil.isNumeric(type.getComponentType());
  }

  public RelBuilder.AggCall resolveAgg(
      BuiltinFunctionName functionName,
      boolean distinct,
      RexNode field,
      List<RexNode> argList,
      CalcitePlanContext context) {
    var implementation = getImplementation(functionName);

    // sum/avg/var/stddev over a multi_value field aggregate every element: lower the field to the
    // MV_ELEMENTS marker (typed as the element) so validation and the handler see a numeric
    // argument. The analytics engine replaces the marker with per-row reductions.
    if (field != null
        && ELEMENT_AGGREGATES.contains(functionName)
        && isNumericArray(field.getType())) {
      field = context.rexBuilder.makeCall(MV_ELEMENTS, field);
    }

    // Validation is done based on original argument types to generate error from user perspective.
    List<RexNode> nodes =
        validateFunctionArgs(implementation, functionName, field, argList, context.rexBuilder);

    var handler = implementation.getValue();
    return nodes != null
        ? handler.apply(distinct, nodes.getFirst(), nodes.subList(1, nodes.size()), context)
        : handler.apply(distinct, field, argList, context);
  }

  static List<RexNode> validateFunctionArgs(
      Pair<CalciteFuncSignature, AggHandler> implementation,
      BuiltinFunctionName functionName,
      RexNode field,
      List<RexNode> argList,
      RexBuilder rexBuilder) {
    CalciteFuncSignature signature = implementation.getKey();

    List<RelDataType> argTypes = new ArrayList<>();
    if (field != null) {
      argTypes.add(field.getType());
    }

    // Currently only PERCENTILE_APPROX, TAKE, EARLIEST, and LATEST have additional arguments.
    // Their additional arguments will always come as a map of <argName, value>
    List<RelDataType> additionalArgTypes =
        argList.stream().map(PlanUtils::derefMapCall).map(RexNode::getType).toList();
    argTypes.addAll(additionalArgTypes);
    List<RexNode> coercionNodes = null;
    if (!signature.match(functionName.getName(), argTypes)) {
      List<RexNode> fields = new ArrayList<>();
      fields.add(field);
      fields.addAll(argList);
      if (CoercionUtils.hasString(fields)) {
        coercionNodes = CoercionUtils.castArguments(rexBuilder, signature.typeChecker(), fields);
      }
      if (coercionNodes == null) {
        String errorMessagePattern =
            argTypes.size() <= 1
                ? "Aggregation function %s expects field type {%s}, but got %s"
                : "Aggregation function %s expects field type and additional arguments {%s}, but"
                    + " got %s";
        throw new ExpressionEvaluationException(
            String.format(
                errorMessagePattern,
                functionName,
                signature.typeChecker().getAllowedSignatures(),
                PlanUtils.getActualSignature(argTypes)));
      }
    }
    return coercionNodes;
  }

  private Pair<CalciteFuncSignature, AggHandler> getImplementation(
      BuiltinFunctionName functionName) {
    var implementation = aggExternalFunctionRegistry.get(functionName);
    if (implementation == null) {
      implementation = aggFunctionRegistry.get(functionName);
    }
    if (implementation == null) {
      throw new IllegalStateException(String.format("Cannot resolve function: %s", functionName));
    }
    return implementation;
  }

  public RexNode resolve(final RexBuilder builder, final String functionName, RexNode... args) {
    Optional<BuiltinFunctionName> funcNameOpt = BuiltinFunctionName.of(functionName);
    if (funcNameOpt.isEmpty()) {
      throw new IllegalArgumentException(String.format("Unsupported function: %s", functionName));
    }
    return resolve(builder, funcNameOpt.get(), args);
  }

  public RexNode resolve(
      final RexBuilder builder, final BuiltinFunctionName functionName, RexNode... args) {
    // Check the external function registry first. This allows the data-storage-dependent
    // function implementations to override the internal ones with the same name.
    List<Pair<CalciteFuncSignature, FunctionImp>> implementList =
        externalFunctionRegistry.get(functionName);
    // If the function is not part of the external registry, check the internal registry.
    if (implementList == null) {
      implementList = functionRegistry.get(functionName);
    }
    if (implementList == null || implementList.isEmpty()) {
      throw new IllegalStateException(String.format("Cannot resolve function: %s", functionName));
    }

    // Make compulsory casts for some functions that require specific casting of arguments.
    // For example, the REDUCE function requires the second argument to be cast to the
    // return type of the lambda function.
    compulsoryCast(builder, functionName, args);

    // Align integer operand widths when a comparison has a scalar subquery on one side; see
    // coerceNumericComparisonOperands for why this is needed for correct decorrelated join keys.
    args = coerceNumericComparisonOperands(builder, functionName, args);

    List<RelDataType> argTypes = Arrays.stream(args).map(RexNode::getType).toList();
    try {
      for (Map.Entry<CalciteFuncSignature, FunctionImp> implement : implementList) {
        if (implement.getKey().match(functionName.getName(), argTypes)) {
          return narrowIntArgs(
              builder,
              implement.getKey().typeChecker(),
              args,
              implement.getValue().resolve(builder, args));
        }
      }

      // If no implementation found with exact match, try to cast arguments to match the
      // signatures.
      RexNode coerced = resolveWithCoercion(builder, functionName, implementList, args);
      if (coerced != null) {
        return coerced;
      }
    } catch (Exception e) {
      throw new ExpressionEvaluationException(
          String.format(
              "Cannot resolve function: %s, arguments: %s, caused by: %s",
              functionName, PlanUtils.getActualSignature(argTypes), e.getMessage()),
          e);
    }
    StringJoiner allowedSignatures = new StringJoiner(",");
    for (var implement : implementList) {
      String signature = implement.getKey().typeChecker().getAllowedSignatures();
      if (!signature.isEmpty()) {
        allowedSignatures.add(signature);
      }
    }
    throw new ExpressionEvaluationException(
        String.format(
            "%s function expects {%s}, but got %s",
            functionName, allowedSignatures, PlanUtils.getActualSignature(argTypes)));
  }

  /**
   * Narrows BIGINT operands of a resolved Calcite built-in call to INTEGER where its runtime method
   * needs a Java {@code int}.
   *
   * <p>PPL widens integer arithmetic to BIGINT for overflow safety (#5603), so {@code 1 + 1} is
   * BIGINT. Type checking still accepts it ({@code SqlTypeFamily.INTEGER} contains BIGINT), but
   * some Calcite runtime methods take a Java {@code int} (e.g. {@code SqlFunctions.left(String,
   * int)}), and code generation cannot pass a {@code long} there. Values outside the int range fail
   * at runtime with an out-of-range error rather than wrapping.
   *
   * <p>The positions come from the runtime methods themselves (see {@link CalciteIntParameters}),
   * so an operand is narrowed only when no overload accepts a {@code long} there; e.g. {@code
   * SUBSTRING}, which has {@code long} overloads, is left as is. When the runtime methods cannot be
   * read (e.g. {@code ITEM}), the signature alternative that accepted these operands decides
   * instead, so {@code ITEM(map, key)} is not narrowed while {@code ITEM(array, index)} is. PPL
   * UDFs are skipped: their runtime methods take {@code long} (enforced by {@code
   * UDFIntParameterTest}).
   */
  private static RexNode narrowIntArgs(
      RexBuilder builder, @Nullable PPLTypeChecker typeChecker, RexNode[] args, RexNode node) {
    if (!(node instanceof RexCall call) || call.getOperator() instanceof SqlUserDefinedFunction) {
      return node;
    }
    List<RexNode> operands = call.getOperands();
    boolean[] narrowable =
        CalciteIntParameters.narrowablePositions(call.getOperator(), operands.size())
            .orElseGet(() -> signatureIntegerPositions(typeChecker, args, call));
    if (narrowable == null) {
      return node;
    }
    List<RexNode> narrowed = null;
    for (int pos = 0; pos < operands.size(); pos++) {
      RexNode operand = operands.get(pos);
      if (!narrowable[pos] || operand.getType().getSqlTypeName() != SqlTypeName.BIGINT) {
        continue;
      }
      if (narrowed == null) {
        narrowed = new ArrayList<>(operands);
      }
      RelDataType intType =
          TYPE_FACTORY.createSqlType(SqlTypeName.INTEGER, operand.getType().isNullable());
      narrowed.set(pos, builder.makeCast(intType, operand));
    }
    return narrowed == null ? node : call.clone(call.getType(), narrowed);
  }

  /**
   * Fallback for {@link #narrowIntArgs}: positions that the signature alternative accepting {@code
   * args} restricts to the INTEGER family, read from the registered signature or else the
   * operator's own checker. Returns {@code null} when the call's operands are not {@code args}
   * (positions would not line up) or no signature can be read.
   */
  private static @Nullable boolean[] signatureIntegerPositions(
      @Nullable PPLTypeChecker typeChecker, RexNode[] args, RexCall call) {
    if (!call.getOperands().equals(Arrays.asList(args))) {
      return null;
    }
    List<RelDataType> types = Arrays.stream(args).map(RexNode::getType).toList();
    List<SqlTypeFamily> families = typeChecker == null ? null : typeChecker.matchedFamilies(types);
    if (families == null) {
      families = PPLTypeChecker.matchedFamilies(call.getOperator().getOperandTypeChecker(), types);
    }
    if (families == null) {
      return null;
    }
    boolean[] positions = new boolean[args.length];
    for (int pos = 0; pos < args.length; pos++) {
      positions[pos] = families.get(pos) == SqlTypeFamily.INTEGER;
    }
    return positions;
  }

  /**
   * Widens the operands of a binary comparison against a scalar subquery to a common integer type
   * when the two operands are integers of differing width (e.g. INT vs BIGINT, SMALLINT vs INT).
   * Returns the original array unchanged for every other case, so only the ambiguous
   * integer-width-against-a-subquery case is touched.
   *
   * <p>Calcite's comparison operators accept mixed integer widths by family, so {@code makeCall(=,
   * int, bigint)} type-checks and evaluates correctly as an ordinary scalar predicate (against a
   * column or literal), which is why those comparisons are left alone. But when one side is a
   * scalar subquery, Calcite's decorrelator turns the comparison into a join whose keys keep their
   * original widths; the generated key extractors then box the two sides as different Java types
   * (e.g. {@code Integer} vs {@code Long}) that never compare equal, so the join silently drops
   * every row. Casting both sides to their least-restrictive common integer type keeps the boolean
   * result identical while making the derived join keys share a single type. This surfaces once
   * integer arithmetic widens (e.g. {@code min(salary) + 1000} is BIGINT) so a subquery result is
   * compared against a narrower column.
   */
  private static RexNode[] coerceNumericComparisonOperands(
      RexBuilder builder, BuiltinFunctionName functionName, RexNode... args) {
    if (args.length != 2 || !BuiltinFunctionName.COMPARATORS.contains(functionName)) {
      return args;
    }
    if (!containsSubQuery(args[0]) && !containsSubQuery(args[1])) {
      return args;
    }
    RelDataType leftType = args[0].getType();
    RelDataType rightType = args[1].getType();
    if (!SqlTypeName.INT_TYPES.contains(leftType.getSqlTypeName())
        || !SqlTypeName.INT_TYPES.contains(rightType.getSqlTypeName())
        || leftType.getSqlTypeName() == rightType.getSqlTypeName()) {
      return args;
    }
    RelDataType commonType =
        builder.getTypeFactory().leastRestrictive(List.of(leftType, rightType));
    if (commonType == null) {
      return args;
    }
    return new RexNode[] {
      builder.makeCast(
          TYPE_FACTORY.createTypeWithNullability(commonType, leftType.isNullable()), args[0]),
      builder.makeCast(
          TYPE_FACTORY.createTypeWithNullability(commonType, rightType.isNullable()), args[1])
    };
  }

  /**
   * Casts a DATE, TIME or TIMESTAMP operand to its string form, the same as {@code cast(value as
   * string)} in PPL, and returns any other operand unchanged.
   */
  private static RexNode castDatetimeToString(RexBuilder builder, RexNode node) {
    SqlTypeName typeName = UserDefinedFunctionUtils.convertRelDataTypeToSqlTypeName(node.getType());
    if (!SqlTypeFamily.DATETIME.getTypeNames().contains(typeName)) {
      return node;
    }
    RelDataType stringType =
        TYPE_FACTORY.createTypeWithNullability(
            TYPE_FACTORY.createSqlType(SqlTypeName.VARCHAR), true);
    return builder.makeCast(stringType, node, true, true);
  }

  /** Whether {@code node} is, or transitively contains, a {@link RexSubQuery}. */
  private static boolean containsSubQuery(RexNode node) {
    if (node instanceof RexSubQuery) {
      return true;
    }
    if (node instanceof RexCall call) {
      return call.getOperands().stream().anyMatch(PPLFuncImpTable::containsSubQuery);
    }
    return false;
  }

  /**
   * Ad-hoc coercion for some functions that require specific casting of arguments. Now it only
   * applies to the REDUCE function.
   */
  private void compulsoryCast(
      final RexBuilder builder, final BuiltinFunctionName functionName, RexNode... args) {

    //noinspection SwitchStatementWithTooFewBranches
    switch (functionName) {
      case BuiltinFunctionName.REDUCE:
        // Set the second argument to the return type of the lambda function, so that
        // code generated with linq4j can correctly accumulate the result.
        RexLambda call = (RexLambda) args[2];
        args[1] = builder.makeCast(call.getType(), args[1], true, true);
        break;
      default:
        break;
    }
  }

  private @Nullable RexNode resolveWithCoercion(
      final RexBuilder builder,
      final BuiltinFunctionName functionName,
      List<Pair<CalciteFuncSignature, FunctionImp>> implementList,
      RexNode... args) {
    if (BuiltinFunctionName.COMPARATORS.contains(functionName)) {
      for (Map.Entry<CalciteFuncSignature, FunctionImp> implement : implementList) {
        var widenedArgs = CoercionUtils.widenArguments(builder, List.of(args));
        if (widenedArgs != null) {
          boolean matchSignature =
              implement
                  .getKey()
                  .typeChecker()
                  .checkOperandTypes(widenedArgs.stream().map(RexNode::getType).toList());
          if (matchSignature) {
            RexNode[] coercedArgs = widenedArgs.toArray(new RexNode[0]);
            return narrowIntArgs(
                builder,
                implement.getKey().typeChecker(),
                coercedArgs,
                implement.getValue().resolve(builder, coercedArgs));
          }
        }
      }
    } else {
      for (Map.Entry<CalciteFuncSignature, FunctionImp> implement : implementList) {
        var signature = implement.getKey();
        var castedArgs =
            CoercionUtils.castArguments(builder, signature.typeChecker(), List.of(args));
        if (castedArgs != null) {
          // If compatible function is found, replace the original RexNode with cast node
          // TODO: check - this is a return-once-found implementation, rest possible combinations
          //  will be skipped.
          //  Maybe can be improved to return the best match? E.g. convert to timestamp when date,
          //  time, and timestamp are all possible.
          RexNode[] coercedArgs = castedArgs.toArray(new RexNode[0]);
          return narrowIntArgs(
              builder,
              signature.typeChecker(),
              coercedArgs,
              implement.getValue().resolve(builder, coercedArgs));
        }
      }
    }
    return null;
  }

  @SuppressWarnings({"UnusedReturnValue", "SameParameterValue"})
  private abstract static class AbstractBuilder {

    /** Maps an operator to an implementation. */
    abstract void register(
        BuiltinFunctionName functionName, FunctionImp functionImp, PPLTypeChecker typeChecker);

    /**
     * Register one or multiple operators under a single function name. This allows function
     * overloading based on operand types.
     *
     * <p>When a function is called, the system will try each registered operator in sequence,
     * checking if the provided arguments match the operator's type requirements. The first operator
     * whose type checker accepts the arguments will be used to execute the function.
     *
     * @param functionName the built-in function name under which to register the operators
     * @param operators the operators to associate with this function name, tried in sequence until
     *     one matches the argument types during resolution
     */
    protected void registerOperator(BuiltinFunctionName functionName, SqlOperator... operators) {
      for (SqlOperator operator : operators) {
        SqlOperandTypeChecker typeChecker;
        if (operator instanceof SqlUserDefinedFunction udfOperator) {
          typeChecker = extractTypeCheckerFromUDF(udfOperator);
        } else {
          typeChecker = operator.getOperandTypeChecker();
        }
        PPLTypeChecker pplTypeChecker =
            wrapSqlOperandTypeChecker(
                typeChecker, operator.getName(), operator instanceof SqlUserDefinedFunction);
        registerOperator(functionName, operator, pplTypeChecker);
      }
    }

    /**
     * Registers an operator for a built-in function name with a specified {@link PPLTypeChecker}.
     * This allows custom type checking logic to be associated with the operator.
     *
     * @param functionName the built-in function name
     * @param operator the SQL operator to register
     * @param typeChecker the type checker to use for validating argument types
     */
    protected void registerOperator(
        BuiltinFunctionName functionName, SqlOperator operator, PPLTypeChecker typeChecker) {
      register(
          functionName,
          (RexBuilder builder, RexNode... args) -> builder.makeCall(operator, args),
          typeChecker);
    }

    protected void registerDivideFunction(BuiltinFunctionName functionName) {
      register(
          functionName,
          (FunctionImp2)
              (builder, left, right) -> {
                SqlOperator operator =
                    CalcitePlanContext.isLegacyPreferred()
                        ? PPLBuiltinOperators.DIVIDE
                        : SqlLibraryOperators.SAFE_DIVIDE;
                return builder.makeCall(operator, left, right);
              },
          PPLTypeChecker.family(SqlTypeFamily.NUMERIC, SqlTypeFamily.NUMERIC));
    }

    /**
     * Register an arithmetic operator ({@code +}, {@code -}, {@code *}) that widens narrow integer
     * operands before applying the operation, deriving the type checker from the operator.
     *
     * <p>Calcite infers {@code SMALLINT op SMALLINT -> SMALLINT} (via {@code ReturnTypes.PLUS} /
     * {@code PRODUCT_NULLABLE}, which fall through to {@code LEAST_RESTRICTIVE}), so the product of
     * two {@code short} columns overflows: DataFusion silently wraps the {@code i16} result while
     * the Calcite Enumerable engine throws {@code ArithmeticException: value out of range}. Casting
     * the operands up (byte/short -> int, int -> long) makes the arithmetic compute at a width that
     * cannot overflow for the widened tier, matching v2 arithmetic intent across all backends.
     */
    protected void registerWideningIntegerOperator(
        BuiltinFunctionName functionName, SqlOperator operator) {
      PPLTypeChecker typeChecker =
          wrapSqlOperandTypeChecker(operator.getOperandTypeChecker(), operator.getName(), false);
      register(functionName, wideningIntegerArithmetic(operator), typeChecker);
    }

    /** Same as above but with an explicit {@link PPLTypeChecker}. */
    protected void registerWideningIntegerOperator(
        BuiltinFunctionName functionName, SqlOperator operator, PPLTypeChecker typeChecker) {
      register(functionName, wideningIntegerArithmetic(operator), typeChecker);
    }

    private static FunctionImp wideningIntegerArithmetic(SqlOperator operator) {
      // +, -, * are strictly binary; FunctionImp2 documents and enforces the two-operand contract.
      return (FunctionImp2)
          (builder, left, right) ->
              builder.makeCall(operator, widenIntegerOperands(builder, left, right));
    }

    private static RexNode[] widenIntegerOperands(RexBuilder builder, RexNode... args) {
      SqlTypeName promoted = promotedIntegerType(args);
      if (promoted == null) {
        return args;
      }
      // Skip widening arithmetic inside higher-order-function lambda bodies (reduce/mvmap/...).
      // Those operands reference lambda parameters whose types are placeholders resolved later by
      // the HOF's own return-type inference (see LambdaUtils.inferReturnTypeFromLambda); wrapping a
      // RexLambdaRef in a CAST breaks that index-based resolution. They also execute JVM-side via
      // linq4j (operands already promote to int), so they never hit the backend wrap path.
      for (RexNode arg : args) {
        if (referencesLambdaParameter(arg)) {
          return args;
        }
      }
      RexNode[] widened = new RexNode[args.length];
      for (int i = 0; i < args.length; i++) {
        RelDataType target = TYPE_FACTORY.createSqlType(promoted, args[i].getType().isNullable());
        widened[i] = builder.makeCast(target, args[i]);
      }
      return widened;
    }

    private static boolean referencesLambdaParameter(RexNode node) {
      if (node instanceof RexLambdaRef) {
        return true;
      }
      if (node instanceof RexCall call) {
        return call.getOperands().stream().anyMatch(AbstractBuilder::referencesLambdaParameter);
      }
      return false;
    }

    /**
     * Target integer type that all operands should widen to, or {@code null} to leave the call
     * untouched (any non-integral operand, e.g. FLOAT/DOUBLE/DECIMAL/DATETIME, defers to Calcite's
     * default inference). byte/short -> INTEGER; anything involving int/long -> BIGINT.
     */
    private static SqlTypeName promotedIntegerType(RexNode... args) {
      boolean needsLong = false;
      for (RexNode arg : args) {
        switch (arg.getType().getSqlTypeName()) {
          case TINYINT, SMALLINT -> {}
          case INTEGER, BIGINT -> needsLong = true;
          default -> {
            return null;
          }
        }
      }
      return needsLong ? SqlTypeName.BIGINT : SqlTypeName.INTEGER;
    }

    void populate() {
      // register operators for comparison
      registerOperator(NOTEQUAL, PPLBuiltinOperators.NOT_EQUALS_IP, SqlStdOperatorTable.NOT_EQUALS);
      registerOperator(EQUAL, PPLBuiltinOperators.EQUALS_IP, SqlStdOperatorTable.EQUALS);
      registerOperator(GREATER, PPLBuiltinOperators.GREATER_IP, SqlStdOperatorTable.GREATER_THAN);
      registerOperator(GTE, PPLBuiltinOperators.GTE_IP, SqlStdOperatorTable.GREATER_THAN_OR_EQUAL);
      registerOperator(LESS, PPLBuiltinOperators.LESS_IP, SqlStdOperatorTable.LESS_THAN);
      registerOperator(LTE, PPLBuiltinOperators.LTE_IP, SqlStdOperatorTable.LESS_THAN_OR_EQUAL);

      // Register std operator
      registerOperator(AND, SqlStdOperatorTable.AND);
      registerOperator(OR, SqlStdOperatorTable.OR);
      registerOperator(NOT, SqlStdOperatorTable.NOT);

      // Register ADDFUNCTION for numeric addition only. Widen narrow integer operands so the sum
      // cannot overflow the (mis-)inferred SMALLINT/TINYINT result type; see
      // registerWideningIntegerOperator.
      registerWideningIntegerOperator(ADDFUNCTION, SqlStdOperatorTable.PLUS);
      registerWideningIntegerOperator(
          SUBTRACTFUNCTION,
          SqlStdOperatorTable.MINUS,
          PPLTypeChecker.wrapFamily((FamilyOperandTypeChecker) OperandTypes.NUMERIC_NUMERIC));
      registerWideningIntegerOperator(
          SUBTRACT,
          SqlStdOperatorTable.MINUS,
          PPLTypeChecker.wrapFamily((FamilyOperandTypeChecker) OperandTypes.NUMERIC_NUMERIC));
      // Add DATETIME-DATETIME variant for timestamp binning support (no integer widening)
      registerOperator(
          SUBTRACT,
          SqlStdOperatorTable.MINUS,
          PPLTypeChecker.family(SqlTypeFamily.DATETIME, SqlTypeFamily.DATETIME));
      registerWideningIntegerOperator(MULTIPLY, SqlStdOperatorTable.MULTIPLY);
      registerWideningIntegerOperator(MULTIPLYFUNCTION, SqlStdOperatorTable.MULTIPLY);
      // Calcite's own checker is not an OR of family checkers, so wrapping it would leave the
      // function unchecked (#5886). Mirror ROUND's explicit checker.
      registerOperator(
          TRUNCATE,
          SqlStdOperatorTable.TRUNCATE,
          PPLTypeChecker.wrapComposite(
              (CompositeOperandTypeChecker)
                  OperandTypes.NUMERIC.or(
                      OperandTypes.family(SqlTypeFamily.NUMERIC, SqlTypeFamily.INTEGER)),
              false));
      registerOperator(ASCII, SqlStdOperatorTable.ASCII);
      registerOperator(LENGTH, SqlStdOperatorTable.CHAR_LENGTH);
      registerOperator(LOWER, SqlStdOperatorTable.LOWER);
      // Calcite's POSITION checker is custom, so declare the PPL signatures explicitly (#5886).
      PPLTypeChecker positionChecker =
          PPLTypeChecker.wrapComposite(
              (CompositeOperandTypeChecker)
                  OperandTypes.family(SqlTypeFamily.CHARACTER, SqlTypeFamily.CHARACTER)
                      .or(
                          OperandTypes.family(
                              SqlTypeFamily.CHARACTER,
                              SqlTypeFamily.CHARACTER,
                              SqlTypeFamily.INTEGER)),
              false);
      registerOperator(POSITION, SqlStdOperatorTable.POSITION, positionChecker);
      registerOperator(LOCATE, SqlStdOperatorTable.POSITION, positionChecker);
      // Register REPLACE with automatic PCRE-to-Java backreference conversion
      register(
          REPLACE,
          (RexBuilder builder, RexNode... args) -> {
            // Validate regex pattern at query planning time
            if (args.length >= 2 && args[1] instanceof RexLiteral) {
              RexLiteral patternLiteral = (RexLiteral) args[1];
              String pattern = patternLiteral.getValueAs(String.class);
              if (pattern != null) {
                try {
                  // Compile pattern to validate it - this will throw PatternSyntaxException if
                  // invalid
                  Pattern.compile(pattern);
                } catch (PatternSyntaxException e) {
                  // Convert to IllegalArgumentException so it's treated as a client error (400)
                  throw new IllegalArgumentException(
                      String.format("Invalid regex pattern '%s': %s", pattern, e.getDescription()),
                      e);
                }
              }
            }

            if (args.length == 3 && args[2] instanceof RexLiteral) {
              RexLiteral literal = (RexLiteral) args[2];
              String replacement = literal.getValueAs(String.class);
              if (replacement != null) {
                // Convert PCRE/sed backreferences (\1, \2) to Java style ($1, $2)
                String javaReplacement = replacement.replaceAll("\\\\(\\d+)", "\\$$1");
                if (!javaReplacement.equals(replacement)) {
                  RexNode convertedLiteral =
                      builder.makeLiteral(
                          javaReplacement,
                          literal.getType(),
                          literal.getTypeName() != SqlTypeName.CHAR);
                  return builder.makeCall(
                      SqlLibraryOperators.REGEXP_REPLACE_3, args[0], args[1], convertedLiteral);
                }
              }
            }
            return builder.makeCall(SqlLibraryOperators.REGEXP_REPLACE_3, args);
          },
          wrapSqlOperandTypeChecker(
              SqlLibraryOperators.REGEXP_REPLACE_3.getOperandTypeChecker(), REPLACE.name(), false));
      registerOperator(UPPER, SqlStdOperatorTable.UPPER);
      registerOperator(ABS, SqlStdOperatorTable.ABS, PPLTypeChecker.family(SqlTypeFamily.NUMERIC));
      registerOperator(
          ACOS, SqlStdOperatorTable.ACOS, PPLTypeChecker.family(SqlTypeFamily.NUMERIC));
      registerOperator(
          ASIN, SqlStdOperatorTable.ASIN, PPLTypeChecker.family(SqlTypeFamily.NUMERIC));
      registerOperator(
          ATAN, SqlStdOperatorTable.ATAN, PPLTypeChecker.family(SqlTypeFamily.NUMERIC));
      registerOperator(
          ATAN2,
          SqlStdOperatorTable.ATAN2,
          PPLTypeChecker.family(SqlTypeFamily.NUMERIC, SqlTypeFamily.NUMERIC));
      // TODO, workaround to support sequence CompositeOperandTypeChecker.
      registerOperator(
          CEIL,
          SqlStdOperatorTable.CEIL,
          PPLTypeChecker.wrapComposite(
              (CompositeOperandTypeChecker)
                  OperandTypes.NUMERIC_OR_INTERVAL.or(
                      OperandTypes.family(SqlTypeFamily.DATETIME, SqlTypeFamily.ANY)),
              false));
      // TODO, workaround to support sequence CompositeOperandTypeChecker.
      registerOperator(
          CEILING,
          SqlStdOperatorTable.CEIL,
          PPLTypeChecker.wrapComposite(
              (CompositeOperandTypeChecker)
                  OperandTypes.NUMERIC_OR_INTERVAL.or(
                      OperandTypes.family(SqlTypeFamily.DATETIME, SqlTypeFamily.ANY)),
              false));
      registerOperator(COS, SqlStdOperatorTable.COS);
      registerOperator(COT, SqlStdOperatorTable.COT);
      registerOperator(DEGREES, SqlStdOperatorTable.DEGREES);
      registerOperator(EXP, SqlStdOperatorTable.EXP);
      // TODO, workaround to support sequence CompositeOperandTypeChecker.
      registerOperator(
          FLOOR,
          SqlStdOperatorTable.FLOOR,
          PPLTypeChecker.wrapComposite(
              (CompositeOperandTypeChecker)
                  OperandTypes.NUMERIC_OR_INTERVAL.or(
                      OperandTypes.family(SqlTypeFamily.DATETIME, SqlTypeFamily.ANY)),
              false));
      registerOperator(LN, SqlStdOperatorTable.LN);
      registerOperator(LOG10, SqlStdOperatorTable.LOG10);
      registerOperator(PI, SqlStdOperatorTable.PI);
      registerOperator(POW, SqlStdOperatorTable.POWER);
      registerOperator(POWER, SqlStdOperatorTable.POWER);
      registerOperator(RADIANS, SqlStdOperatorTable.RADIANS);
      registerOperator(RAND, SqlStdOperatorTable.RAND);
      // TODO, workaround to support sequence CompositeOperandTypeChecker.
      registerOperator(
          ROUND,
          SqlStdOperatorTable.ROUND,
          PPLTypeChecker.wrapComposite(
              (CompositeOperandTypeChecker)
                  OperandTypes.NUMERIC.or(
                      OperandTypes.family(SqlTypeFamily.NUMERIC, SqlTypeFamily.INTEGER)),
              false));
      registerOperator(SIGN, SqlStdOperatorTable.SIGN);
      registerOperator(SIGNUM, SqlStdOperatorTable.SIGN);
      registerOperator(SIN, SqlStdOperatorTable.SIN);
      registerOperator(TAN, SqlStdOperatorTable.TAN);
      registerOperator(CBRT, SqlStdOperatorTable.CBRT);

      registerOperator(IFNULL, SqlStdOperatorTable.COALESCE);
      registerOperator(EARLIEST, PPLBuiltinOperators.EARLIEST);
      registerOperator(LATEST, PPLBuiltinOperators.LATEST);
      registerOperator(COALESCE, PPLBuiltinOperators.ENHANCED_COALESCE);

      // Register library operator
      registerOperator(REGEXP, SqlLibraryOperators.REGEXP);
      registerOperator(REGEXP_MATCH, SqlLibraryOperators.REGEXP_CONTAINS);
      // Calcite's variadic REPEAT checkers cannot be wrapped, so declare them explicitly (#5886).
      registerOperator(
          CONCAT,
          SqlLibraryOperators.CONCAT_FUNCTION,
          PPLTypeChecker.repeat(1, SqlTypeFamily.CHARACTER, SqlTypeFamily.DATETIME));
      registerOperator(
          CONCAT_WS,
          SqlLibraryOperators.CONCAT_WS,
          PPLTypeChecker.repeat(2, SqlTypeFamily.CHARACTER, SqlTypeFamily.DATETIME));
      registerOperator(REVERSE, SqlLibraryOperators.REVERSE);
      registerOperator(RIGHT, SqlLibraryOperators.RIGHT);
      registerOperator(LEFT, SqlLibraryOperators.LEFT);
      registerOperator(LOG2, SqlLibraryOperators.LOG2);
      registerOperator(MD5, SqlLibraryOperators.MD5);
      registerOperator(SHA1, SqlLibraryOperators.SHA1);
      registerOperator(CRC32, SqlLibraryOperators.CRC32);
      registerOperator(INTERNAL_REGEXP_REPLACE_PG_4, SqlLibraryOperators.REGEXP_REPLACE_PG_4);
      registerOperator(INTERNAL_REGEXP_REPLACE_5, SqlLibraryOperators.REGEXP_REPLACE_5);
      registerOperator(INTERNAL_TRANSLATE3, SqlLibraryOperators.TRANSLATE3);

      // Register eval functions for PPL scalar max() and min() calls
      registerOperator(SCALAR_MAX, PPLBuiltinOperators.SCALAR_MAX);
      registerOperator(SCALAR_MIN, PPLBuiltinOperators.SCALAR_MIN);

      // Register PPL UDF operator
      registerOperator(COSH, PPLBuiltinOperators.COSH);
      registerOperator(SINH, PPLBuiltinOperators.SINH);
      registerOperator(EXPM1, PPLBuiltinOperators.EXPM1);
      registerOperator(RINT, PPLBuiltinOperators.RINT);
      registerOperator(SPAN, PPLBuiltinOperators.SPAN);
      registerOperator(SPAN_BUCKET, PPLBuiltinOperators.SPAN_BUCKET);
      registerOperator(WIDTH_BUCKET, PPLBuiltinOperators.WIDTH_BUCKET);
      registerOperator(MINSPAN_BUCKET, PPLBuiltinOperators.MINSPAN_BUCKET);
      registerOperator(RANGE_BUCKET, PPLBuiltinOperators.RANGE_BUCKET);
      registerOperator(E, PPLBuiltinOperators.E);
      registerOperator(CONV, PPLBuiltinOperators.CONV);
      registerOperator(MOD, PPLBuiltinOperators.MOD);
      registerOperator(MODULUS, PPLBuiltinOperators.MOD);
      registerOperator(MODULUSFUNCTION, PPLBuiltinOperators.MOD);
      registerDivideFunction(DIVIDE);
      registerDivideFunction(DIVIDEFUNCTION);
      registerOperator(SHA2, PPLBuiltinOperators.SHA2);
      registerOperator(CIDRMATCH, PPLBuiltinOperators.CIDRMATCH);
      registerOperator(INTERNAL_GROK, PPLBuiltinOperators.GROK);
      registerOperator(INTERNAL_PARSE, PPLBuiltinOperators.PARSE);
      registerOperator(MATCH, PPLBuiltinOperators.MATCH);
      registerOperator(MATCH_PHRASE, PPLBuiltinOperators.MATCH_PHRASE);
      registerOperator(MATCH_BOOL_PREFIX, PPLBuiltinOperators.MATCH_BOOL_PREFIX);
      registerOperator(MATCH_PHRASE_PREFIX, PPLBuiltinOperators.MATCH_PHRASE_PREFIX);
      registerOperator(SIMPLE_QUERY_STRING, PPLBuiltinOperators.SIMPLE_QUERY_STRING);
      registerOperator(QUERY_STRING, PPLBuiltinOperators.QUERY_STRING);
      registerOperator(MULTI_MATCH, PPLBuiltinOperators.MULTI_MATCH);
      registerOperator(QUERY, PPLBuiltinOperators.QUERY);
      registerOperator(WILDCARD_QUERY, PPLBuiltinOperators.WILDCARD_QUERY);
      registerOperator(WILDCARDQUERY, PPLBuiltinOperators.WILDCARD_QUERY);
      registerOperator(MATCH_QUERY, PPLBuiltinOperators.MATCH);
      registerOperator(MATCHQUERY, PPLBuiltinOperators.MATCH);
      registerOperator(MATCHPHRASE, PPLBuiltinOperators.MATCH_PHRASE);
      registerOperator(MATCHPHRASEQUERY, PPLBuiltinOperators.MATCH_PHRASE);
      registerOperator(MULTIMATCH, PPLBuiltinOperators.MULTI_MATCH);
      registerOperator(MULTIMATCHQUERY, PPLBuiltinOperators.MULTI_MATCH);
      registerOperator(REX_EXTRACT, PPLBuiltinOperators.REX_EXTRACT);
      registerOperator(REX_EXTRACT_MULTI, PPLBuiltinOperators.REX_EXTRACT_MULTI);
      registerOperator(REX_OFFSET, PPLBuiltinOperators.REX_OFFSET);

      // Register PPL Datetime UDF operator
      registerOperator(TIMESTAMP, PPLBuiltinOperators.TIMESTAMP);
      registerOperator(DATE, PPLBuiltinOperators.DATE);
      registerOperator(TIME, PPLBuiltinOperators.TIME);
      registerOperator(UTC_TIME, PPLBuiltinOperators.UTC_TIME);
      registerOperator(UTC_DATE, PPLBuiltinOperators.UTC_DATE);
      registerOperator(UTC_TIMESTAMP, PPLBuiltinOperators.UTC_TIMESTAMP);
      registerOperator(YEAR, PPLBuiltinOperators.YEAR);
      registerOperator(YEARWEEK, PPLBuiltinOperators.YEARWEEK);
      registerOperator(WEEKDAY, PPLBuiltinOperators.WEEKDAY);
      registerOperator(UNIX_TIMESTAMP, PPLBuiltinOperators.UNIX_TIMESTAMP);
      registerOperator(STRFTIME, PPLBuiltinOperators.STRFTIME);
      registerOperator(TO_SECONDS, PPLBuiltinOperators.TO_SECONDS);
      registerOperator(TO_DAYS, PPLBuiltinOperators.TO_DAYS);
      registerOperator(ADDTIME, PPLBuiltinOperators.ADDTIME);
      registerOperator(SUBTIME, PPLBuiltinOperators.SUBTIME);
      registerOperator(ADDDATE, PPLBuiltinOperators.ADDDATE);
      registerOperator(SUBDATE, PPLBuiltinOperators.SUBDATE);
      registerOperator(DATE_ADD, PPLBuiltinOperators.DATE_ADD);
      registerOperator(DATE_SUB, PPLBuiltinOperators.DATE_SUB);
      registerOperator(EXTRACT, PPLBuiltinOperators.EXTRACT);
      registerOperator(QUARTER, PPLBuiltinOperators.QUARTER);
      registerOperator(MONTH, PPLBuiltinOperators.MONTH);
      registerOperator(MONTH_OF_YEAR, PPLBuiltinOperators.MONTH);
      registerOperator(DAY, PPLBuiltinOperators.DAY);
      registerOperator(DAYOFMONTH, PPLBuiltinOperators.DAY);
      registerOperator(DAY_OF_MONTH, PPLBuiltinOperators.DAY);
      registerOperator(DAYOFWEEK, PPLBuiltinOperators.DAY_OF_WEEK);
      registerOperator(DAY_OF_WEEK, PPLBuiltinOperators.DAY_OF_WEEK);
      registerOperator(DAYOFYEAR, PPLBuiltinOperators.DAY_OF_YEAR);
      registerOperator(DAY_OF_YEAR, PPLBuiltinOperators.DAY_OF_YEAR);
      registerOperator(HOUR, PPLBuiltinOperators.HOUR);
      registerOperator(HOUR_OF_DAY, PPLBuiltinOperators.HOUR);
      registerOperator(MINUTE, PPLBuiltinOperators.MINUTE);
      registerOperator(MINUTE_OF_HOUR, PPLBuiltinOperators.MINUTE);
      registerOperator(MINUTE_OF_DAY, PPLBuiltinOperators.MINUTE_OF_DAY);
      registerOperator(SECOND, PPLBuiltinOperators.SECOND);
      registerOperator(SECOND_OF_MINUTE, PPLBuiltinOperators.SECOND);
      registerOperator(MICROSECOND, PPLBuiltinOperators.MICROSECOND);
      registerOperator(CURRENT_TIMESTAMP, PPLBuiltinOperators.NOW);
      registerOperator(NOW, PPLBuiltinOperators.NOW);
      registerOperator(LOCALTIMESTAMP, PPLBuiltinOperators.NOW);
      registerOperator(LOCALTIME, PPLBuiltinOperators.NOW);
      registerOperator(CURTIME, PPLBuiltinOperators.CURRENT_TIME);
      registerOperator(CURRENT_TIME, PPLBuiltinOperators.CURRENT_TIME);
      registerOperator(CURRENT_DATE, PPLBuiltinOperators.CURRENT_DATE);
      registerOperator(CURDATE, PPLBuiltinOperators.CURRENT_DATE);
      registerOperator(DATE_FORMAT, PPLBuiltinOperators.DATE_FORMAT);
      registerOperator(TIME_FORMAT, PPLBuiltinOperators.TIME_FORMAT);
      registerOperator(DAYNAME, PPLBuiltinOperators.DAYNAME);
      registerOperator(MONTHNAME, PPLBuiltinOperators.MONTHNAME);
      registerOperator(CONVERT_TZ, PPLBuiltinOperators.CONVERT_TZ);
      registerOperator(DATEDIFF, PPLBuiltinOperators.DATEDIFF);
      registerOperator(DATETIME, PPLBuiltinOperators.DATETIME);
      registerOperator(TIMESTAMPDIFF, PPLBuiltinOperators.TIMESTAMPDIFF);
      registerOperator(LAST_DAY, PPLBuiltinOperators.LAST_DAY);
      registerOperator(FROM_DAYS, PPLBuiltinOperators.FROM_DAYS);
      registerOperator(FROM_UNIXTIME, PPLBuiltinOperators.FROM_UNIXTIME);
      registerOperator(GET_FORMAT, PPLBuiltinOperators.GET_FORMAT);
      registerOperator(MAKEDATE, PPLBuiltinOperators.MAKEDATE);
      registerOperator(MAKETIME, PPLBuiltinOperators.MAKETIME);
      registerOperator(PERIOD_ADD, PPLBuiltinOperators.PERIOD_ADD);
      registerOperator(PERIOD_DIFF, PPLBuiltinOperators.PERIOD_DIFF);
      registerOperator(SEC_TO_TIME, PPLBuiltinOperators.SEC_TO_TIME);
      registerOperator(STR_TO_DATE, PPLBuiltinOperators.STR_TO_DATE);
      registerOperator(SYSDATE, PPLBuiltinOperators.SYSDATE);
      registerOperator(TIME_TO_SEC, PPLBuiltinOperators.TIME_TO_SEC);
      registerOperator(TIMEDIFF, PPLBuiltinOperators.TIMEDIFF);
      registerOperator(TIMESTAMPADD, PPLBuiltinOperators.TIMESTAMPADD);
      registerOperator(WEEK, PPLBuiltinOperators.WEEK);
      registerOperator(WEEK_OF_YEAR, PPLBuiltinOperators.WEEK);
      registerOperator(WEEKOFYEAR, PPLBuiltinOperators.WEEK);

      registerOperator(INTERNAL_PATTERN_PARSER, PPLBuiltinOperators.PATTERN_PARSER);
      registerOperator(TONUMBER, PPLBuiltinOperators.TONUMBER);
      registerOperator(TOSTRING, PPLBuiltinOperators.TOSTRING);

      // Register PPL Convert command functions
      registerOperator(AUTO, PPLBuiltinOperators.AUTO);
      registerOperator(NUM, PPLBuiltinOperators.NUM);
      registerOperator(RMCOMMA, PPLBuiltinOperators.RMCOMMA);
      registerOperator(RMUNIT, PPLBuiltinOperators.RMUNIT);
      registerOperator(MEMK, PPLBuiltinOperators.MEMK);
      registerOperator(CTIME, PPLBuiltinOperators.CTIME);
      registerOperator(MKTIME, PPLBuiltinOperators.MKTIME);
      registerOperator(MSTIME, PPLBuiltinOperators.MSTIME);
      registerOperator(DUR2SEC, PPLBuiltinOperators.DUR2SEC);

      register(
          TOSTRING,
          (FunctionImp1)
              (builder, source) ->
                  builder.makeCast(TYPE_FACTORY.createSqlType(SqlTypeName.VARCHAR, true), source),
          PPLTypeChecker.family(SqlTypeFamily.ANY));

      // Register MVJOIN to use Calcite's ARRAY_JOIN
      registerOperator(MVJOIN, SqlLibraryOperators.ARRAY_JOIN);

      // Register SPLIT with custom logic for empty delimiter
      // Case 1: Delimiter is not empty string, use SPLIT
      // Case 2: Delimiter is empty string, use REGEXP_EXTRACT_ALL with '.' pattern
      // A DATE, TIME or TIMESTAMP input is implicitly cast to its string form first, the same as
      // split(cast(value as string), delimiter), to match SPL where every value is splittable.
      FunctionImp2 splitImpl =
          (builder, str, delimiter) -> {
            RexNode source = castDatetimeToString(builder, str);
            // Create condition: delimiter = ''
            RexNode emptyString = builder.makeLiteral("");
            RexNode isEmptyDelimiter =
                builder.makeCall(SqlStdOperatorTable.EQUALS, delimiter, emptyString);

            // For empty delimiter: split into characters using REGEXP_EXTRACT_ALL with '.'
            // pattern This matches each individual character
            RexNode dotPattern = builder.makeLiteral(".");
            RexNode splitChars =
                builder.makeCall(SqlLibraryOperators.REGEXP_EXTRACT_ALL, source, dotPattern);

            // For non-empty delimiter: use standard SPLIT
            RexNode normalSplit = builder.makeCall(SqlLibraryOperators.SPLIT, source, delimiter);

            // Use CASE to choose between the two approaches
            // CASE WHEN isEmptyDelimiter THEN splitChars ELSE normalSplit END
            return builder.makeCall(
                SqlStdOperatorTable.CASE, isEmptyDelimiter, splitChars, normalSplit);
          };
      register(
          SPLIT,
          splitImpl,
          PPLTypeChecker.family(SqlTypeFamily.CHARACTER, SqlTypeFamily.CHARACTER));
      register(
          SPLIT, splitImpl, PPLTypeChecker.family(SqlTypeFamily.DATETIME, SqlTypeFamily.CHARACTER));

      // Register MVINDEX to use Calcite's ITEM/ARRAY_SLICE with index normalization. A non-array
      // first argument is treated as a one-element array, as SPL treats a single-value field as a
      // one-element multivalue field (see MVIndexFunctionImp).
      MVIndexFunctionImp mvIndexImpl = new MVIndexFunctionImp();
      register(
          MVINDEX,
          mvIndexImpl,
          PPLTypeChecker.wrapComposite(
              (CompositeOperandTypeChecker)
                  OperandTypes.family(SqlTypeFamily.ARRAY, SqlTypeFamily.INTEGER)
                      .or(
                          OperandTypes.family(
                              SqlTypeFamily.ARRAY, SqlTypeFamily.INTEGER, SqlTypeFamily.INTEGER)),
              false));
      register(
          MVINDEX,
          mvIndexImpl,
          PPLTypeChecker.wrapComposite(
              (CompositeOperandTypeChecker)
                  OperandTypes.family(SqlTypeFamily.ANY, SqlTypeFamily.INTEGER)
                      .or(
                          OperandTypes.family(
                              SqlTypeFamily.ANY, SqlTypeFamily.INTEGER, SqlTypeFamily.INTEGER)),
              false));

      registerOperator(ARRAY, PPLBuiltinOperators.ARRAY);
      registerOperator(MVAPPEND, PPLBuiltinOperators.MVAPPEND);
      registerOperator(MVDEDUP, SqlLibraryOperators.ARRAY_DISTINCT);
      registerOperator(MVFIND, PPLBuiltinOperators.MVFIND);
      registerOperator(MVZIP, PPLBuiltinOperators.MVZIP);
      registerOperator(MVMAP, PPLBuiltinOperators.TRANSFORM);
      registerOperator(MAP_APPEND, PPLBuiltinOperators.MAP_APPEND);
      registerOperator(MAP_CONCAT, SqlLibraryOperators.MAP_CONCAT);
      registerOperator(MAP_REMOVE, PPLBuiltinOperators.MAP_REMOVE);
      registerOperator(ARRAY_LENGTH, SqlLibraryOperators.ARRAY_LENGTH);
      registerOperator(ARRAY_SLICE, SqlLibraryOperators.ARRAY_SLICE);
      registerOperator(ARRAY_COMPACT, SqlLibraryOperators.ARRAY_COMPACT);
      registerOperator(FORALL, PPLBuiltinOperators.FORALL);
      registerOperator(EXISTS, PPLBuiltinOperators.EXISTS);
      registerOperator(FILTER, PPLBuiltinOperators.FILTER);
      registerOperator(TRANSFORM, PPLBuiltinOperators.TRANSFORM);
      registerOperator(REDUCE, PPLBuiltinOperators.REDUCE);
      registerOperator(FOREACH_JSON_ARRAY, PPLBuiltinOperators.FOREACH_JSON_ARRAY);
      registerOperator(FOREACH_PAIR_COLLECTION, PPLBuiltinOperators.FOREACH_PAIR_COLLECTION);
      registerOperator(FOREACH_STATE, PPLBuiltinOperators.FOREACH_STATE);

      // Register Json function
      register(
          JSON_ARRAY,
          ((builder, args) ->
              builder.makeCall(
                  SqlStdOperatorTable.JSON_ARRAY,
                  Stream.concat(Stream.of(builder.makeFlag(NULL_ON_NULL)), Arrays.stream(args))
                      .toArray(RexNode[]::new))),
          null);
      register(
          JSON_OBJECT,
          ((builder, args) ->
              builder.makeCall(
                  SqlStdOperatorTable.JSON_OBJECT,
                  Stream.concat(Stream.of(builder.makeFlag(NULL_ON_NULL)), Arrays.stream(args))
                      .toArray(RexNode[]::new))),
          null);
      registerOperator(JSON, PPLBuiltinOperators.JSON);
      registerOperator(JSON_ARRAY_LENGTH, PPLBuiltinOperators.JSON_ARRAY_LENGTH);
      registerOperator(JSON_EXTRACT, PPLBuiltinOperators.JSON_EXTRACT);
      registerOperator(JSON_KEYS, PPLBuiltinOperators.JSON_KEYS);
      registerOperator(JSON_VALID, SqlStdOperatorTable.IS_JSON_VALUE);
      registerOperator(JSON_SET, PPLBuiltinOperators.JSON_SET);
      registerOperator(JSON_DELETE, PPLBuiltinOperators.JSON_DELETE);
      registerOperator(JSON_APPEND, PPLBuiltinOperators.JSON_APPEND);
      registerOperator(JSON_EXTEND, PPLBuiltinOperators.JSON_EXTEND);
      registerOperator(JSON_EXTRACT_ALL, PPLBuiltinOperators.JSON_EXTRACT_ALL); // internal

      // Register operators with a different type checker

      // Register ADD (+ symbol) for string concatenation
      // Replaced type checker since CONCAT also supports array concatenation
      registerOperator(
          ADD,
          SqlStdOperatorTable.CONCAT,
          PPLTypeChecker.family(SqlTypeFamily.CHARACTER, SqlTypeFamily.CHARACTER));
      // Register ADD (+ symbol) for numeric addition
      // Replace type checker since PLUS also supports binary addition. Widen narrow integer
      // operands so the sum cannot overflow the (mis-)inferred SMALLINT/TINYINT result type.
      registerWideningIntegerOperator(
          ADD,
          SqlStdOperatorTable.PLUS,
          PPLTypeChecker.family(SqlTypeFamily.NUMERIC, SqlTypeFamily.NUMERIC));
      // Replace with a custom CompositeOperandTypeChecker to check both operands as
      // SqlStdOperatorTable.ITEM.getOperandTypeChecker() checks only the first
      // operand instead
      // of all operands.
      registerOperator(
          INTERNAL_ITEM,
          SqlStdOperatorTable.ITEM,
          PPLTypeChecker.wrapComposite(
              (CompositeOperandTypeChecker)
                  OperandTypes.family(SqlTypeFamily.ARRAY, SqlTypeFamily.INTEGER)
                      .or(OperandTypes.family(SqlTypeFamily.MAP, SqlTypeFamily.ANY)),
              false));
      // A `nested` mapping is exposed as ARRAY<ROW<...>>, so `events.name` becomes
      // ITEM(<array-of-rows>, 'name'). By default, Calcite types this as the whole ROW because it
      // never looks at the field name — so a later `events.count > 4` fails with
      // "Unsupported conversion for Relational Data type: ROW".
      // Fix: look 'name' up in the ROW and type the result as that field. Must be registered before
      // the (IGNORE, CHARACTER) catch-all in the next registration below — that fallback would
      // otherwise match ITEM(<array-of-rows>, 'name') first and re-apply the stock whole-ROW
      // typing.
      register(
          INTERNAL_ITEM,
          (FunctionImp2)
              (builder, array, key) -> {
                RelDataType arrayType = array.getType();
                RelDataType component = arrayType.getComponentType();
                if (component != null
                    && component.isStruct()
                    && key instanceof RexLiteral literal
                    && SqlTypeFamily.CHARACTER.contains(literal.getType())) {
                  String fieldName = literal.getValueAs(String.class);
                  RelDataTypeField field = component.getField(fieldName, true, false);
                  if (field != null) {
                    // Nullable: an empty array yields NULL, independent of field nullability.
                    RelDataType fieldType =
                        builder.getTypeFactory().createTypeWithNullability(field.getType(), true);
                    return builder.makeCall(
                        fieldType, SqlStdOperatorTable.ITEM, List.of(array, key));
                  }
                }
                return builder.makeCall(SqlStdOperatorTable.ITEM, array, key);
              },
          PPLTypeChecker.family(SqlTypeFamily.ARRAY, SqlTypeFamily.CHARACTER));
      registerOperator(
          INTERNAL_ITEM,
          SqlStdOperatorTable.ITEM,
          PPLTypeChecker.family(SqlTypeFamily.IGNORE, SqlTypeFamily.CHARACTER));
      registerOperator(
          XOR,
          SqlStdOperatorTable.NOT_EQUALS,
          PPLTypeChecker.family(SqlTypeFamily.BOOLEAN, SqlTypeFamily.BOOLEAN));
      // SqlStdOperatorTable.CASE.getOperandTypeChecker is null. We manually create a type checker
      // for it. The second and third operands are required to be of the same type. If not,  it will
      // throw an IllegalArgumentException with information Can't find leastRestrictive type
      registerOperator(
          IF,
          SqlStdOperatorTable.CASE,
          PPLTypeChecker.family(SqlTypeFamily.BOOLEAN, SqlTypeFamily.ANY, SqlTypeFamily.ANY));
      // Re-define the type checker for is not null, is present, and is null since
      // their original type checker ANY isn't compatible with struct types.
      registerOperator(
          IS_NOT_NULL,
          SqlStdOperatorTable.IS_NOT_NULL,
          PPLTypeChecker.family(SqlTypeFamily.IGNORE));
      registerOperator(
          IS_PRESENT, SqlStdOperatorTable.IS_NOT_NULL, PPLTypeChecker.family(SqlTypeFamily.IGNORE));
      registerOperator(
          IS_NULL, SqlStdOperatorTable.IS_NULL, PPLTypeChecker.family(SqlTypeFamily.IGNORE));
      registerOperator(
          ISNULL, SqlStdOperatorTable.IS_NULL, PPLTypeChecker.family(SqlTypeFamily.IGNORE));

      // Register implementation.
      // Note, make the implementation an individual class if too complex.
      register(
          TRIM,
          (FunctionImp1)
              (builder, arg) ->
                  builder.makeCall(
                      SqlStdOperatorTable.TRIM,
                      builder.makeFlag(Flag.BOTH),
                      builder.makeLiteral(" "),
                      arg),
          PPLTypeChecker.family(SqlTypeFamily.CHARACTER));

      register(
          LTRIM,
          (FunctionImp1)
              (builder, arg) ->
                  builder.makeCall(
                      SqlStdOperatorTable.TRIM,
                      builder.makeFlag(Flag.LEADING),
                      builder.makeLiteral(" "),
                      arg),
          PPLTypeChecker.family(SqlTypeFamily.CHARACTER));
      register(
          RTRIM,
          (FunctionImp1)
              (builder, arg) ->
                  builder.makeCall(
                      SqlStdOperatorTable.TRIM,
                      builder.makeFlag(Flag.TRAILING),
                      builder.makeLiteral(" "),
                      arg),
          PPLTypeChecker.family(SqlTypeFamily.CHARACTER));
      registerOperator(
          ATAN,
          SqlStdOperatorTable.ATAN2,
          PPLTypeChecker.family(SqlTypeFamily.NUMERIC, SqlTypeFamily.NUMERIC));
      register(
          STRCMP,
          (FunctionImp2)
              (builder, arg1, arg2) -> builder.makeCall(SqlLibraryOperators.STRCMP, arg2, arg1),
          PPLTypeChecker.family(SqlTypeFamily.CHARACTER, SqlTypeFamily.CHARACTER));
      // SqlStdOperatorTable.SUBSTRING.getOperandTypeChecker is null. We manually
      // create a type
      // checker for it.
      register(
          SUBSTRING,
          (RexBuilder builder, RexNode... args) ->
              builder.makeCall(SqlStdOperatorTable.SUBSTRING, args),
          PPLTypeChecker.wrapComposite(
              (CompositeOperandTypeChecker)
                  OperandTypes.family(SqlTypeFamily.CHARACTER, SqlTypeFamily.INTEGER)
                      .or(
                          OperandTypes.family(
                              SqlTypeFamily.CHARACTER,
                              SqlTypeFamily.INTEGER,
                              SqlTypeFamily.INTEGER)),
              false));
      register(
          SUBSTR,
          (RexBuilder builder, RexNode... args) ->
              builder.makeCall(SqlStdOperatorTable.SUBSTRING, args),
          PPLTypeChecker.wrapComposite(
              (CompositeOperandTypeChecker)
                  OperandTypes.family(SqlTypeFamily.CHARACTER, SqlTypeFamily.INTEGER)
                      .or(
                          OperandTypes.family(
                              SqlTypeFamily.CHARACTER,
                              SqlTypeFamily.INTEGER,
                              SqlTypeFamily.INTEGER)),
              false));
      register(
          LOG,
          (FunctionImp2)
              (builder, arg1, arg2) -> builder.makeCall(SqlLibraryOperators.LOG, arg2, arg1),
          PPLTypeChecker.family(SqlTypeFamily.NUMERIC, SqlTypeFamily.NUMERIC));
      register(
          LOG,
          (FunctionImp1)
              (builder, arg) ->
                  builder.makeCall(
                      SqlLibraryOperators.LOG,
                      arg,
                      builder.makeApproxLiteral(BigDecimal.valueOf(Math.E))),
          PPLTypeChecker.family(SqlTypeFamily.NUMERIC));
      // SqlStdOperatorTable.SQRT is declared but not implemented. The call to SQRT in Calcite is
      // converted to POWER(x, 0.5).
      register(
          SQRT,
          (FunctionImp1)
              (builder, arg) ->
                  builder.makeCall(
                      SqlStdOperatorTable.POWER,
                      arg,
                      builder.makeApproxLiteral(BigDecimal.valueOf(0.5))),
          PPLTypeChecker.family(SqlTypeFamily.NUMERIC));
      register(
          TYPEOF,
          (FunctionImp1)
              (builder, arg) ->
                  builder.makeLiteral(getLegacyTypeName(arg.getType(), QueryType.PPL)),
          null);
      register(
          NULLIF,
          (FunctionImp2)
              (builder, arg1, arg2) ->
                  builder.makeCall(
                      SqlStdOperatorTable.CASE,
                      builder.makeCall(SqlStdOperatorTable.EQUALS, arg1, arg2),
                      builder.makeNullLiteral(arg1.getType()),
                      arg1),
          PPLTypeChecker.wrapComparable((SameOperandTypeChecker) OperandTypes.SAME_SAME));
      // PPL isempty(x) — TRUE iff x is NULL or an empty string. We express this as
      //   OR(IS_NULL(x), CHAR_LENGTH(x) = 0)
      // rather than reusing SqlStdOperatorTable.IS_EMPTY: the latter is the SQL:2003
      // multiset/collection IS EMPTY predicate (its OperandTypeChecker is
      // OperandTypes.COLLECTION_OR_MAP and its enumerable runtime calls
      // java.util.Collection.isEmpty() reflectively). Passing a string operand only
      // worked by coincidence — RexBuilder.makeCall bypasses the operand checker, and
      // Calcite's enumerable codegen emits a bare `target.isEmpty()` call that happens
      // to bind to String.isEmpty() at Janino compile time. The CHAR_LENGTH form makes
      // the string semantics explicit, lets every backend translate the predicate
      // through their normal length / equality bindings, and works on any code path
      // that doesn't go through Calcite's enumerable runtime (e.g. Substrait emission
      // for analytics-engine, which has no IS EMPTY mapping).
      register(
          IS_EMPTY,
          (FunctionImp1)
              (builder, arg) ->
                  builder.makeCall(
                      SqlStdOperatorTable.OR,
                      builder.makeCall(SqlStdOperatorTable.IS_NULL, arg),
                      builder.makeCall(
                          SqlStdOperatorTable.EQUALS,
                          builder.makeCall(SqlStdOperatorTable.CHAR_LENGTH, arg),
                          builder.makeExactLiteral(BigDecimal.ZERO))),
          PPLTypeChecker.family(SqlTypeFamily.ANY));
      register(
          IS_BLANK,
          (FunctionImp1)
              (builder, arg) ->
                  builder.makeCall(
                      SqlStdOperatorTable.OR,
                      builder.makeCall(SqlStdOperatorTable.IS_NULL, arg),
                      builder.makeCall(
                          SqlStdOperatorTable.EQUALS,
                          builder.makeCall(
                              SqlStdOperatorTable.CHAR_LENGTH,
                              builder.makeCall(
                                  SqlStdOperatorTable.TRIM,
                                  builder.makeFlag(Flag.BOTH),
                                  builder.makeLiteral(" "),
                                  arg)),
                          builder.makeExactLiteral(BigDecimal.ZERO))),
          PPLTypeChecker.family(SqlTypeFamily.ANY));
      register(
          ILIKE,
          (FunctionImp2)
              (builder, arg1, arg2) ->
                  builder.makeCall(
                      SqlLibraryOperators.ILIKE, arg1, arg2, builder.makeLiteral("\\")),
          PPLTypeChecker.family(SqlTypeFamily.STRING, SqlTypeFamily.STRING));
      register(
          LIKE,
          (FunctionImp3)
              (builder, arg1, arg2, arg3) ->
                  ((RexLiteral) arg3).getValueAs(Boolean.class)
                      ? builder.makeCall(
                          SqlStdOperatorTable.LIKE, arg1, arg2, builder.makeLiteral("\\"))
                      : builder.makeCall(
                          SqlLibraryOperators.ILIKE, arg1, arg2, builder.makeLiteral("\\")),
          PPLTypeChecker.family(SqlTypeFamily.STRING, SqlTypeFamily.STRING, SqlTypeFamily.BOOLEAN));
    }
  }

  private static class Builder extends AbstractBuilder {
    private final Map<BuiltinFunctionName, List<Pair<CalciteFuncSignature, FunctionImp>>> map =
        new HashMap<>();

    @Override
    void register(
        BuiltinFunctionName functionName, FunctionImp implement, PPLTypeChecker typeChecker) {
      CalciteFuncSignature signature =
          new CalciteFuncSignature(functionName.getName(), typeChecker);
      if (map.containsKey(functionName)) {
        map.get(functionName).add(Pair.of(signature, implement));
      } else {
        map.put(functionName, new ArrayList<>(List.of(Pair.of(signature, implement))));
      }
    }
  }

  private static class AggBuilder {
    private static final double MEDIAN_PERCENTILE = 50.0;
    private final Map<BuiltinFunctionName, Pair<CalciteFuncSignature, AggHandler>> map =
        new HashMap<>();

    void register(
        BuiltinFunctionName functionName, AggHandler aggHandler, PPLTypeChecker typeChecker) {
      CalciteFuncSignature signature =
          new CalciteFuncSignature(functionName.getName(), typeChecker);
      map.put(functionName, Pair.of(signature, aggHandler));
    }

    void registerOperator(BuiltinFunctionName functionName, SqlAggFunction aggFunction) {
      registerOperator(functionName, aggFunction, field -> aggFunction);
    }

    void registerOperator(
        BuiltinFunctionName functionName,
        SqlAggFunction typeCheckerSource,
        Function<RexNode, SqlAggFunction> aggFunctionSelector) {
      SqlOperandTypeChecker innerTypeChecker = extractTypeCheckerFromUDF(typeCheckerSource);
      PPLTypeChecker typeChecker =
          wrapSqlOperandTypeChecker(innerTypeChecker, functionName.name(), true);
      AggHandler handler =
          (distinct, field, argList, ctx) -> {
            List<RexNode> newArgList =
                argList.stream().map(PlanUtils::derefMapCall).collect(Collectors.toList());
            return UserDefinedFunctionUtils.makeAggregateCall(
                aggFunctionSelector.apply(field), List.of(field), newArgList, ctx.relBuilder);
          };
      register(functionName, handler, typeChecker);
    }

    /**
     * Registers MIN/MAX. Over a multi_value (ARRAY) field the aggregate runs over every element:
     * the argument is reduced per row with {@code ARRAY_MIN}/{@code ARRAY_MAX}, so {@code
     * max(codes)} becomes {@code MAX(ARRAY_MAX(codes))} and is typed as the element, not the array.
     * Empty and null arrays reduce to null and are ignored.
     */
    void registerMinMaxOperator(
        BuiltinFunctionName functionName, SqlAggFunction aggFunction, SqlOperator listReduction) {
      SqlOperandTypeChecker innerTypeChecker = extractTypeCheckerFromUDF(aggFunction);
      PPLTypeChecker typeChecker =
          wrapSqlOperandTypeChecker(innerTypeChecker, functionName.name(), true);
      AggHandler handler =
          (distinct, field, argList, ctx) -> {
            RexNode arg =
                field.getType().getSqlTypeName() == SqlTypeName.ARRAY
                    ? ctx.relBuilder.call(listReduction, field)
                    : field;
            List<RexNode> newArgList =
                argList.stream().map(PlanUtils::derefMapCall).collect(Collectors.toList());
            return UserDefinedFunctionUtils.makeAggregateCall(
                aggFunction, List.of(arg), newArgList, ctx.relBuilder);
          };
      register(functionName, handler, typeChecker);
    }

    /** Registers checked integral sums while retaining standard SUM behavior for other types. */
    void registerSumOperator() {
      registerOperator(
          SUM,
          SqlStdOperatorTable.SUM,
          field ->
              isIntegral(field.getType().getSqlTypeName())
                  ? PPLBuiltinOperators.CHECKED_LONG_SUM
                  : SqlStdOperatorTable.SUM);
    }

    private static boolean isIntegral(SqlTypeName typeName) {
      return SqlTypeName.INT_TYPES.contains(typeName);
    }

    void populate() {
      registerMinMaxOperator(MAX, SqlStdOperatorTable.MAX, SqlLibraryOperators.ARRAY_MAX);
      registerMinMaxOperator(MIN, SqlStdOperatorTable.MIN, SqlLibraryOperators.ARRAY_MIN);
      registerSumOperator();
      registerOperator(VARSAMP, PPLBuiltinOperators.VAR_SAMP_NULLABLE);
      registerOperator(VARPOP, PPLBuiltinOperators.VAR_POP_NULLABLE);
      registerOperator(STDDEV_SAMP, PPLBuiltinOperators.STDDEV_SAMP_NULLABLE);
      registerOperator(STDDEV_POP, PPLBuiltinOperators.STDDEV_POP_NULLABLE);
      registerOperator(TAKE, PPLBuiltinOperators.TAKE);
      registerOperator(INTERNAL_PATTERN, PPLBuiltinOperators.INTERNAL_PATTERN);
      registerOperator(LIST, PPLBuiltinOperators.LIST);
      registerOperator(VALUES, PPLBuiltinOperators.VALUES);
      // Logical marker so PPL parser succeeds on dc()/distinct_count()/distinct_count_approx()
      // regardless of which execution path the query takes. OpenSearchExecutionEngine registers
      // a real HyperLogLog++ implementation in aggExternalFunctionRegistry which overrides this
      // marker via the external-first lookup precedence in getImplementation(). Other backends
      // (DataFusion / analytics-engine) rewrite the operator before substrait emission and never
      // execute the marker.
      registerOperator(DISTINCT_COUNT_APPROX, PPLBuiltinOperators.DISTINCT_COUNT_APPROX);

      register(
          AVG,
          (distinct, field, argList, ctx) -> {
            if (field.getType().getSqlTypeName() == SqlTypeName.BIGINT) {
              return ctx.relBuilder
                  .aggregateCall(PPLBuiltinOperators.BIGINT_AVG, field)
                  .distinct(distinct);
            }
            return ctx.relBuilder.avg(distinct, null, field);
          },
          wrapSqlOperandTypeChecker(
              SqlStdOperatorTable.AVG.getOperandTypeChecker(), AVG.name(), false));

      register(
          COUNT,
          (distinct, field, argList, ctx) -> {
            if (field == null) {
              // count() without arguments should count all rows
              return ctx.relBuilder.count(distinct, null);
            } else {
              // count(field) should count non-null values of the field
              return ctx.relBuilder.count(distinct, null, field);
            }
          },
          wrapSqlOperandTypeChecker(PPLOperandTypes.OPTIONAL_ANY, COUNT.name(), false));

      register(
          PERCENTILE_APPROX,
          (distinct, field, argList, ctx) -> {
            if (field.getType() == null) {
              throw new IllegalArgumentException("Field type cannot be null");
            }
            List<RexNode> newArgList =
                argList.stream().map(PlanUtils::derefMapCall).collect(Collectors.toList());
            newArgList.add(ctx.rexBuilder.makeFlag(field.getType().getSqlTypeName()));
            return UserDefinedFunctionUtils.makeAggregateCall(
                PPLBuiltinOperators.PERCENTILE_APPROX, List.of(field), newArgList, ctx.relBuilder);
          },
          wrapSqlOperandTypeChecker(
              extractTypeCheckerFromUDF(PPLBuiltinOperators.PERCENTILE_APPROX),
              PERCENTILE_APPROX.name(),
              false));

      register(
          MEDIAN,
          (distinct, field, argList, ctx) -> {
            if (distinct) {
              throw new IllegalArgumentException("MEDIAN does not support DISTINCT");
            }
            if (!argList.isEmpty()) {
              throw new IllegalArgumentException("MEDIAN takes no additional arguments");
            }
            if (field.getType() == null) {
              throw new IllegalArgumentException("Field type cannot be null");
            }
            List<RexNode> medianArgList =
                List.of(
                    ctx.rexBuilder.makeExactLiteral(BigDecimal.valueOf(MEDIAN_PERCENTILE)),
                    ctx.rexBuilder.makeFlag(field.getType().getSqlTypeName()));
            return UserDefinedFunctionUtils.makeAggregateCall(
                PPLBuiltinOperators.PERCENTILE_APPROX,
                List.of(field),
                medianArgList,
                ctx.relBuilder);
          },
          wrapSqlOperandTypeChecker(
              PPLOperandTypes.NUMERIC.getInnerTypeChecker(), MEDIAN.name(), false));

      register(
          EARLIEST,
          (distinct, field, argList, ctx) -> {
            List<RexNode> args = resolveTimeField(argList, ctx);
            return UserDefinedFunctionUtils.makeAggregateCall(
                SqlStdOperatorTable.ARG_MIN, List.of(field), args, ctx.relBuilder);
          },
          wrapSqlOperandTypeChecker(
              PPLOperandTypes.ANY_OPTIONAL_TIMESTAMP, EARLIEST.name(), false));

      register(
          LATEST,
          (distinct, field, argList, ctx) -> {
            List<RexNode> args = resolveTimeField(argList, ctx);
            return UserDefinedFunctionUtils.makeAggregateCall(
                SqlStdOperatorTable.ARG_MAX, List.of(field), args, ctx.relBuilder);
          },
          wrapSqlOperandTypeChecker(
              PPLOperandTypes.ANY_OPTIONAL_TIMESTAMP, EARLIEST.name(), false));

      // Register FIRST function - uses document order
      register(
          FIRST,
          (distinct, field, argList, ctx) -> {
            // Use our custom FirstAggFunction for document order aggregation
            return ctx.relBuilder.aggregateCall(PPLBuiltinOperators.FIRST, field);
          },
          wrapSqlOperandTypeChecker(
              PPLBuiltinOperators.FIRST.getOperandTypeChecker(), FIRST.name(), false));

      // Register LAST function - uses document order
      register(
          LAST,
          (distinct, field, argList, ctx) -> {
            // Use our custom LastAggFunction for document order aggregation
            return ctx.relBuilder.aggregateCall(PPLBuiltinOperators.LAST, field);
          },
          wrapSqlOperandTypeChecker(
              PPLBuiltinOperators.LAST.getOperandTypeChecker(), LAST.name(), false));
    }
  }

  static List<RexNode> resolveTimeField(List<RexNode> argList, CalcitePlanContext ctx) {
    if (argList.isEmpty()) {
      // Try to find @timestamp field
      var timestampField = ctx.relBuilder.peek().getRowType().getField("@timestamp", false, false);
      if (timestampField == null) {
        throw new IllegalArgumentException(
            "Default @timestamp field not found. Please specify a time field explicitly.");
      }
      return List.of(
          ctx.rexBuilder.makeInputRef(timestampField.getType(), timestampField.getIndex()));
    } else {
      return argList.stream().map(PlanUtils::derefMapCall).collect(Collectors.toList());
    }
  }

  /**
   * Wraps a {@link SqlOperandTypeChecker} into a {@link PPLTypeChecker} for use in function
   * signature validation.
   *
   * @param typeChecker the original SQL operand type checker
   * @param functionName the name of the function for error reporting
   * @param isUserDefinedFunction true if the function is user-defined, false otherwise
   * @return a {@link PPLTypeChecker} that delegates to the provided {@code typeChecker}
   */
  private static PPLTypeChecker wrapSqlOperandTypeChecker(
      SqlOperandTypeChecker typeChecker, String functionName, boolean isUserDefinedFunction) {
    PPLTypeChecker pplTypeChecker;
    if (typeChecker instanceof ImplicitCastOperandTypeChecker implicitCastTypeChecker) {
      pplTypeChecker = PPLTypeChecker.wrapFamily(implicitCastTypeChecker);
    } else if (typeChecker instanceof CompositeOperandTypeChecker compositeTypeChecker) {
      // UDFs implement their own composite type checkers, which always use OR logic for
      // argument
      // types. Verifying the composition type would require accessing a protected field in
      // CompositeOperandTypeChecker. If access to this field is not allowed, type checking will
      // be skipped, so we avoid checking the composition type here.

      // If compositeTypeChecker contains operand checkers other than family type checkers or
      // other than OR compositions, the function with be registered with a null type checker,
      // which means the function will not be type checked.
      try {
        pplTypeChecker = PPLTypeChecker.wrapComposite(compositeTypeChecker, !isUserDefinedFunction);
      } catch (IllegalArgumentException | UnsupportedOperationException e) {
        logger.debug(
            String.format(
                "Failed to create composite type checker for operator: %s. Will skip its type"
                    + " checking",
                functionName),
            e);
        pplTypeChecker = null;
      }
    } else if (typeChecker instanceof SameOperandTypeChecker comparableTypeChecker) {
      // Comparison operators like EQUAL, GREATER_THAN, LESS_THAN, etc.
      // SameOperandTypeCheckers like COALESCE, IFNULL, etc.
      pplTypeChecker = PPLTypeChecker.wrapComparable(comparableTypeChecker);
    } else if (typeChecker instanceof UDFOperandMetadata.UDTOperandMetadata udtOperandMetadata) {
      pplTypeChecker = PPLTypeChecker.wrapUDT(udtOperandMetadata.allowedParamTypes());
    } else if (typeChecker != null) {
      pplTypeChecker = PPLTypeChecker.wrapDefault(typeChecker);
    } else {
      logger.info(
          "Cannot create type checker for function: {}. Will skip its type checking", functionName);
      pplTypeChecker = null;
    }
    return pplTypeChecker;
  }

  /**
   * Extracts the underlying {@link SqlOperandTypeChecker} from a {@link SqlOperator}.
   *
   * <p>For user-defined functions (UDFs) and user-defined aggregate functions (UDAFs), the {@link
   * SqlOperandTypeChecker} is typically wrapped in a {@link UDFOperandMetadata}, which contains the
   * actual type checker used for operand validation. Most of these wrapped type checkers are
   * defined in {@link org.opensearch.sql.calcite.utils.PPLOperandTypes}. This method retrieves the
   * inner type checker from {@link UDFOperandMetadata} if present.
   *
   * <p>For Calcite's built-in operators, its type checker is returned directly.
   *
   * @param operator the {@link SqlOperator}, which may be a Calcite built-in operator, a
   *     user-defined function, or a user-defined aggregation function
   * @return the underlying {@link SqlOperandTypeChecker} instance, or {@code null} if not available
   */
  private static SqlOperandTypeChecker extractTypeCheckerFromUDF(SqlOperator operator) {
    SqlOperandTypeChecker typeChecker = operator.getOperandTypeChecker();
    if (typeChecker instanceof UDFOperandMetadata) {
      UDFOperandMetadata udfOperandMetadata = (UDFOperandMetadata) typeChecker;
      return udfOperandMetadata.getInnerTypeChecker();
    }
    return typeChecker;
  }
}
