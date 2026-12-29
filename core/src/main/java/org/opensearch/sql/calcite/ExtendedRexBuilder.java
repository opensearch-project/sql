/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.calcite;

import com.google.common.collect.ImmutableList;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import org.apache.calcite.avatica.util.TimeUnit;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.runtime.SqlFunctions;
import org.apache.calcite.sql.SqlIntervalQualifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.opensearch.sql.ast.expression.SpanUnit;
import org.opensearch.sql.calcite.type.AbstractExprRelDataType;
import org.opensearch.sql.calcite.utils.OpenSearchTypeFactory;
import org.opensearch.sql.data.type.ExprCoreType;
import org.opensearch.sql.exception.ExpressionEvaluationException;
import org.opensearch.sql.exception.SemanticCheckException;
import org.opensearch.sql.expression.function.PPLBuiltinOperators;

public class ExtendedRexBuilder extends RexBuilder {

  public ExtendedRexBuilder(RexBuilder rexBuilder) {
    super(rexBuilder.getTypeFactory());
  }

  public RexNode coalesce(RexNode... nodes) {
    return this.makeCall(SqlStdOperatorTable.COALESCE, nodes);
  }

  public RexNode equals(RexNode n1, RexNode n2) {
    return this.makeCall(SqlStdOperatorTable.EQUALS, n1, n2);
  }

  public RexNode and(RexNode left, RexNode right) {
    final RelDataType booleanType = this.getTypeFactory().createSqlType(SqlTypeName.BOOLEAN);
    return this.makeCall(booleanType, SqlStdOperatorTable.AND, List.of(left, right));
  }

  public RelDataType commonType(RexNode... nodes) {
    return this.getTypeFactory()
        .leastRestrictive(Arrays.stream(nodes).map(RexNode::getType).toList());
  }

  public SqlIntervalQualifier createIntervalUntil(SpanUnit unit) {
    TimeUnit timeUnit;
    switch (unit) {
      case MICROSECOND:
      case US:
        timeUnit = TimeUnit.MICROSECOND;
        break;
      case MILLISECOND:
      case MS:
        timeUnit = TimeUnit.MILLISECOND;
        break;
      case SECONDS:
      case SECOND:
      case SECS:
      case SEC:
      case S:
        timeUnit = TimeUnit.SECOND;
        break;
      case MINUTES:
      case MINUTE:
      case MINS:
      case MIN:
      case m:
        timeUnit = TimeUnit.MINUTE;
        break;
      case HOURS:
      case HOUR:
      case HRS:
      case HR:
      case H:
        timeUnit = TimeUnit.HOUR;
        break;
      case DAYS:
      case DAY:
      case D:
        timeUnit = TimeUnit.DAY;
        break;
      case WEEKS:
      case WEEK:
      case W:
        timeUnit = TimeUnit.WEEK;
        break;
      case MONTHS:
      case MONTH:
      case MON:
      case M:
        timeUnit = TimeUnit.MONTH;
        break;
      case QUARTERS:
      case QUARTER:
      case QTRS:
      case QTR:
      case Q:
        timeUnit = TimeUnit.QUARTER;
        break;
      case YEARS:
      case YEAR:
      case Y:
        timeUnit = TimeUnit.YEAR;
        break;
      default:
        timeUnit = TimeUnit.EPOCH;
    }
    return new SqlIntervalQualifier(timeUnit, timeUnit, SqlParserPos.ZERO);
  }

  @Override
  public RexNode makeCast(
      SqlParserPos pos,
      RelDataType type,
      RexNode exp,
      boolean matchNullability,
      boolean safe,
      RexLiteral format) {
    final SqlTypeName sqlType = type.getSqlTypeName();
    RelDataType sourceType = exp.getType();
    // Calcite bug which doesn't consider to cast literal to boolean
    if (exp instanceof RexLiteral && sqlType == SqlTypeName.BOOLEAN) {
      if (exp.equals(makeLiteral("1", typeFactory.createSqlType(SqlTypeName.CHAR, 1)))) {
        return makeLiteral(true, type);
      } else if (exp.equals(makeLiteral("0", typeFactory.createSqlType(SqlTypeName.CHAR, 1)))) {
        return makeLiteral(false, type);
      } else if (SqlTypeUtil.isExactNumeric(sourceType)) {
        return makeCall(
            type,
            SqlStdOperatorTable.NOT_EQUALS,
            ImmutableList.of(exp, makeZeroLiteral(sourceType)));
        // TODO https://github.com/opensearch-project/sql/issues/3443
        // Current, we align the behaviour of Spark and Postgres, to align with OpenSearch V2,
        // enable following commented codes.
        //      } else {
        //        return makeCall(type,
        //            SqlStdOperatorTable.NOT_EQUALS,
        //            ImmutableList.of(exp, makeZeroLiteral(sourceType)));
      }
    } else if (OpenSearchTypeFactory.isUserDefinedType(type)) {
      if (RexLiteral.isNullLiteral(exp)) {
        return super.makeCast(pos, type, exp, matchNullability, safe, format);
      }
      var udt = ((AbstractExprRelDataType<?>) type).getUdt();
      var argExprType = OpenSearchTypeFactory.convertRelDataTypeToExprType(sourceType);
      return switch (udt) {
        case EXPR_DATE -> makeCall(type, PPLBuiltinOperators.DATE, List.of(exp));
        case EXPR_TIME -> makeCall(type, PPLBuiltinOperators.TIME, List.of(exp));
        case EXPR_TIMESTAMP -> makeCall(type, PPLBuiltinOperators.TIMESTAMP, List.of(exp));
        case EXPR_IP -> {
          if (argExprType == ExprCoreType.IP) {
            yield exp;
          } else if (argExprType == ExprCoreType.STRING) {
            yield makeCall(type, PPLBuiltinOperators.IP, List.of(exp));
          }
          // Throwing error inside implementation will be suppressed by Calcite, thus
          // throwing 500 error. Therefore, we throw error here to ensure the error
          // information is displayed properly.
          throw new ExpressionEvaluationException(
              String.format(
                  Locale.ROOT,
                  "Cannot convert %s to IP, only STRING and IP types are supported",
                  argExprType));
        }
        default ->
            throw new SemanticCheckException(
                String.format(Locale.ROOT, "Cannot cast from %s to %s", argExprType, udt.name()));
      };
    }
    // Calcite folds a safe cast of a non-numeric string literal to NULL, except below FLOOR and
    // CEIL. There the generated code parses the literal in a static initializer, outside the try
    // block of the cast, and the whole query fails. Fold it here.
    else if (safe && isNonNumericStringLiteral(exp, sqlType)) {
      return makeNullLiteral(type);
    }
    // Calcite compiles SAFE_CAST into a lambda, and the lambda cannot read the non-final local that
    // holds the value of a CASE operand ("Cannot access non-final local variable
    // case_when_value"). Push the cast into the branches so no SAFE_CAST has a CASE operand.
    else if (safe && exp.getKind() == SqlKind.CASE) {
      List<RexNode> operands = ((RexCall) exp).getOperands();
      List<RexNode> casted = new ArrayList<>(operands.size());
      for (int i = 0; i < operands.size(); i++) {
        boolean isResult = i % 2 == 1 || i == operands.size() - 1;
        RexNode operand = operands.get(i);
        if (isResult) {
          // Apply the CASE's unified type first (int and double branches give double), so the
          // string form matches casting the whole CASE: cast(case(.. 0 else d) as string) is 0.0.
          if (operand.getType().getSqlTypeName() != exp.getType().getSqlTypeName()) {
            operand = makeCast(pos, exp.getType(), operand, matchNullability, safe, format);
          }
          operand = makeCast(pos, type, operand, matchNullability, safe, format);
        }
        casted.add(operand);
      }
      return makeCall(type, SqlStdOperatorTable.CASE, casted);
    }
    // Calcite rewrites BOOLEAN -> exact numeric casts into CASE expressions, but has no such
    // rewrite for approximate numeric targets, so the generated code passes a boolean to
    // Primitive.numberValueRoundDown(Number) and fails to compile. Map TRUE/FALSE to 1.0/0.0 here,
    // matching the integer casts and the v2 engine.
    else if (SqlTypeUtil.isBoolean(sourceType) && SqlTypeUtil.isApproximateNumeric(type)) {
      return makeCastBooleanToApproximateNumeric(type, exp);
    }
    // Use a custom operator when casting floating point or decimal number to a character type.
    // This patch is necessary because in Calcite, 0.0F is cast to 0E0, decimal 0.x to x
    else if ((SqlTypeUtil.isApproximateNumeric(sourceType) || SqlTypeUtil.isDecimal(sourceType))
        && SqlTypeUtil.isCharacter(type)) {
      // NUMBER_TO_STRING uses java's built-in method to get the string representation of a number
      return makeCall(type, PPLBuiltinOperators.NUMBER_TO_STRING, List.of(exp));
    }
    // VARCHAR → VARBINARY for ip/binary fields. Emit BINARY(varchar) as a placeholder
    // RexCall the analytics backend adapter rewrites into a VARBINARY literal.
    else if (sqlType == SqlTypeName.VARBINARY
        && sourceType.getSqlTypeName() == SqlTypeName.VARCHAR) {
      return makeCall(type, PPLBuiltinOperators.BINARY, List.of(exp));
    }
    return super.makeCast(pos, type, exp, matchNullability, safe, format);
  }

  /**
   * Whether the expression is a string literal that Calcite's generated code cannot parse as the
   * given BIGINT or floating point type.
   */
  private static boolean isNonNumericStringLiteral(RexNode exp, SqlTypeName targetType) {
    if (!SqlTypeUtil.isCharacter(exp.getType()) || !(exp instanceof RexLiteral literal)) {
      return false;
    }
    String value = literal.getValueAs(String.class);
    if (value == null) {
      return false;
    }
    try {
      switch (targetType) {
        case BIGINT -> SqlFunctions.toLong(value);
        case FLOAT, REAL, DOUBLE -> SqlFunctions.toDouble(value);
        default -> {}
      }
      return false;
    } catch (IllegalArgumentException e) {
      return true;
    }
  }

  /**
   * Casts a BOOLEAN expression to an approximate numeric type (FLOAT/REAL or DOUBLE): TRUE becomes
   * 1.0, FALSE becomes 0.0 and NULL stays NULL.
   */
  private RexNode makeCastBooleanToApproximateNumeric(RelDataType toType, RexNode exp) {
    final RelDataType literalType = typeFactory.createTypeWithNullability(toType, false);
    final RexNode casted =
        makeCall(
            toType,
            SqlStdOperatorTable.CASE,
            ImmutableList.of(
                exp, makeApproxLiteral(BigDecimal.ONE, literalType), makeZeroLiteral(literalType)));
    if (!exp.getType().isNullable()) {
      return casted;
    }
    return makeCall(
        toType,
        SqlStdOperatorTable.CASE,
        ImmutableList.of(
            makeCall(SqlStdOperatorTable.IS_NOT_NULL, exp), casted, makeNullLiteral(toType)));
  }
}
