/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.expression.function;

import com.google.common.collect.Lists;
import java.lang.reflect.Field;
import java.lang.reflect.InaccessibleObjectException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import lombok.RequiredArgsConstructor;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.sql.SqlIntervalQualifier;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.CompositeOperandTypeChecker;
import org.apache.calcite.sql.type.FamilyOperandTypeChecker;
import org.apache.calcite.sql.type.ImplicitCastOperandTypeChecker;
import org.apache.calcite.sql.type.SameOperandTypeChecker;
import org.apache.calcite.sql.type.SqlOperandTypeChecker;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.util.Pair;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.opensearch.sql.calcite.type.AbstractExprRelDataType;
import org.opensearch.sql.calcite.type.ExprIPType;
import org.opensearch.sql.calcite.utils.OpenSearchTypeFactory;
import org.opensearch.sql.calcite.utils.OpenSearchTypeFactory.ExprUDT;
import org.opensearch.sql.calcite.utils.UserDefinedFunctionUtils;
import org.opensearch.sql.data.type.ExprCoreType;
import org.opensearch.sql.data.type.ExprType;

/**
 * A custom type checker interface for PPL (Piped Processing Language) functions.
 *
 * <p>Provides operand type validation based on specified type families, similar to Calcite's {@link
 * SqlOperandTypeChecker}, but adapted for PPL function requirements. This abstraction is necessary
 * because {@code SqlOperandTypeChecker::checkOperandTypes(SqlCallBinding, boolean)} cannot be
 * directly used for type checking at the logical plan level.
 */
public interface PPLTypeChecker {
  /**
   * Validates the operand types.
   *
   * @param types the list of operand types to validate
   * @return true if the operand types are valid, false otherwise
   */
  boolean checkOperandTypes(List<RelDataType> types);

  /**
   * Get a string representation of the allowed signatures. The format is like {@code
   * [STRING,STRING]|[INTEGER,INTEGER]}.
   *
   * @return a string representation of the allowed signatures
   */
  String getAllowedSignatures();

  /**
   * Get a list of all possible parameter type combinations for the function.
   *
   * @return a list of lists, where each inner list represents an allowed parameter type combination
   */
  List<List<RelDataType>> getParameterTypes();

  /**
   * Returns the operand type families of the signature alternative that accepts {@code types}, or
   * {@code null} when no alternative accepts them or the checker does not expose per-position
   * families.
   */
  default @Nullable List<SqlTypeFamily> matchedFamilies(List<RelDataType> types) {
    return null;
  }

  /**
   * Returns the operand type families of the alternative of a Calcite {@code checker} that accepts
   * {@code types}, or {@code null} when none does or the checker's structure cannot be read.
   * Handles family checkers, OR compositions, and SEQUENCE compositions of single-operand checkers.
   */
  static @Nullable List<SqlTypeFamily> matchedFamilies(
      @Nullable SqlOperandTypeChecker checker, List<RelDataType> types) {
    if (checker == null || !checker.getOperandCountRange().isValidCount(types.size())) {
      return null;
    }
    if (checker instanceof CompositeOperandTypeChecker composite) {
      CompositeOperandTypeChecker.Composition composition = compositionOf(composite);
      if (composition == CompositeOperandTypeChecker.Composition.OR) {
        for (SqlOperandTypeChecker rule : composite.getRules()) {
          List<SqlTypeFamily> families = matchedFamilies(rule, types);
          if (families != null) {
            return families;
          }
        }
      } else if (composition == CompositeOperandTypeChecker.Composition.SEQUENCE
          && composite.getRules().size() == types.size()) {
        List<SqlTypeFamily> families = new ArrayList<>();
        for (SqlOperandTypeChecker rule : composite.getRules()) {
          if (!(rule instanceof ImplicitCastOperandTypeChecker singleOperand)) {
            return null;
          }
          families.add(singleOperand.getOperandSqlTypeFamily(0));
        }
        return validateOperands(families, types) ? families : null;
      }
      return null;
    }
    if (checker instanceof ImplicitCastOperandTypeChecker implicitCast) {
      List<SqlTypeFamily> families =
          IntStream.range(0, types.size()).mapToObj(implicitCast::getOperandSqlTypeFamily).toList();
      return validateOperands(families, types) ? families : null;
    }
    return null;
  }

  private static boolean validateOperands(
      List<SqlTypeFamily> funcTypeFamilies, List<RelDataType> operandTypes) {
    // If the number of actual operands does not match expectation, return false
    if (funcTypeFamilies.size() != operandTypes.size()) {
      return false;
    }
    for (int i = 0; i < operandTypes.size(); i++) {
      SqlTypeName paramType =
          UserDefinedFunctionUtils.convertRelDataTypeToSqlTypeName(operandTypes.get(i));
      SqlTypeFamily funcTypeFamily = funcTypeFamilies.get(i);
      if (paramType.getFamily() == SqlTypeFamily.IGNORE || funcTypeFamily == SqlTypeFamily.IGNORE) {
        continue;
      }
      if (!funcTypeFamily.getTypeNames().contains(paramType)) {
        return false;
      }
    }
    return true;
  }

  /**
   * A custom {@code PPLTypeChecker} that validates operand types against a list of {@link
   * SqlTypeFamily}. Instances can be created using {@link #family(SqlTypeFamily...)}.
   */
  class PPLFamilyTypeChecker implements PPLTypeChecker {
    private final List<SqlTypeFamily> families;

    public PPLFamilyTypeChecker(SqlTypeFamily... families) {
      this.families = List.of(families);
    }

    @Override
    public boolean checkOperandTypes(List<RelDataType> types) {
      if (families.size() != types.size()) return false;
      return validateOperands(families, types);
    }

    @Override
    public String getAllowedSignatures() {
      return PPLTypeChecker.getFamilySignature(families);
    }

    @Override
    public List<List<RelDataType>> getParameterTypes() {
      return PPLTypeChecker.getRelDataTypeSignatures(families);
    }

    @Override
    public @Nullable List<SqlTypeFamily> matchedFamilies(List<RelDataType> types) {
      return checkOperandTypes(types) ? families : null;
    }

    @Override
    public String toString() {
      return String.format("PPLFamilyTypeChecker[families=%s]", getAllowedSignatures());
    }
  }

  /**
   * A {@code PPLTypeChecker} for variadic functions: at least {@code min} operands, each of the
   * same {@link SqlTypeFamily}. Instances can be created using {@link #repeat(int, SqlTypeFamily)}.
   */
  class PPLRepeatFamilyTypeChecker implements PPLTypeChecker {
    // shortcut: signatures are enumerated up to MAX_ARGS operands (as the Calcite-backed checkers
    // do); calls with more operands still validate, they just get no coercion candidates.
    private static final int MAX_ARGS = 10;
    private final int min;
    private final SqlTypeFamily family;
    // Families that are also accepted and then cast to {@code family} (e.g. datetime to string).
    private final List<SqlTypeFamily> castable;

    public PPLRepeatFamilyTypeChecker(int min, SqlTypeFamily family, SqlTypeFamily... castable) {
      this.min = min;
      this.family = family;
      this.castable = List.of(castable);
    }

    @Override
    public boolean checkOperandTypes(List<RelDataType> types) {
      if (types.size() < min) {
        return false;
      }
      for (RelDataType type : types) {
        boolean ok = validateOperands(List.of(family), List.of(type));
        for (int i = 0; !ok && i < castable.size(); i++) {
          ok = validateOperands(List.of(castable.get(i)), List.of(type));
        }
        if (!ok) {
          return false;
        }
      }
      return true;
    }

    @Override
    public String getAllowedSignatures() {
      return PPLTypeChecker.formatSignatures(getParameterTypes());
    }

    @Override
    public List<List<RelDataType>> getParameterTypes() {
      List<List<RelDataType>> signatures = new ArrayList<>();
      for (int i = min; i <= MAX_ARGS; i++) {
        signatures.addAll(getRelDataTypeSignatures(Collections.nCopies(i, family)));
      }
      return signatures;
    }

    @Override
    public @Nullable List<SqlTypeFamily> matchedFamilies(List<RelDataType> types) {
      return checkOperandTypes(types) ? Collections.nCopies(types.size(), family) : null;
    }
  }

  /**
   * A {@code PPLTypeChecker} implementation that wraps a Calcite {@link
   * ImplicitCastOperandTypeChecker}.
   *
   * <p>This checker delegates operand count and type validation to the wrapped Calcite type
   * checker, allowing PPL functions to leverage Calcite's implicit casting and type family logic
   * for operand validation.
   */
  class PPLFamilyTypeCheckerWrapper implements PPLTypeChecker {
    protected final ImplicitCastOperandTypeChecker innerTypeChecker;

    public PPLFamilyTypeCheckerWrapper(ImplicitCastOperandTypeChecker typeChecker) {
      this.innerTypeChecker = typeChecker;
    }

    @Override
    public boolean checkOperandTypes(List<RelDataType> types) {
      if (innerTypeChecker instanceof SqlOperandTypeChecker sqlOperandTypeChecker
          && !sqlOperandTypeChecker.getOperandCountRange().isValidCount(types.size())) return false;
      List<SqlTypeFamily> families =
          IntStream.range(0, types.size())
              .mapToObj(innerTypeChecker::getOperandSqlTypeFamily)
              .collect(Collectors.toList());
      return validateOperands(families, types);
    }

    @Override
    public String getAllowedSignatures() {
      if (innerTypeChecker instanceof FamilyOperandTypeChecker familyOperandTypeChecker) {
        var allowedSignatures = getRelDataTypeSignatures(familyOperandTypeChecker);
        return PPLTypeChecker.formatSignatures(allowedSignatures);
      } else {
        return "";
      }
    }

    @Override
    public List<List<RelDataType>> getParameterTypes() {
      if (innerTypeChecker instanceof FamilyOperandTypeChecker familyOperandTypeChecker) {
        return getRelDataTypeSignatures(familyOperandTypeChecker);
      } else {
        // If the inner type checker is not a FamilyOperandTypeChecker, we cannot provide
        // parameter types.
        return Collections.emptyList();
      }
    }

    @Override
    public @Nullable List<SqlTypeFamily> matchedFamilies(List<RelDataType> types) {
      return innerTypeChecker instanceof SqlOperandTypeChecker sqlOperandTypeChecker
          ? PPLTypeChecker.matchedFamilies(sqlOperandTypeChecker, types)
          : null;
    }
  }

  /**
   * A {@code PPLTypeChecker} implementation that wraps a Calcite {@link
   * CompositeOperandTypeChecker}.
   *
   * <p>This checker allows for the composition of multiple operand type checkers, enabling flexible
   * validation of operand types in PPL functions.
   *
   * <p>The implementation currently supports only OR compositions of {@link
   * ImplicitCastOperandTypeChecker}.
   */
  class PPLCompositeTypeChecker implements PPLTypeChecker {

    private final List<? extends SqlOperandTypeChecker> allowedRules;

    public PPLCompositeTypeChecker(CompositeOperandTypeChecker typeChecker) {
      allowedRules = typeChecker.getRules();
    }

    private static boolean validateWithFamilyTypeChecker(
        SqlOperandTypeChecker checker, List<RelDataType> types) {
      if (!checker.getOperandCountRange().isValidCount(types.size())) {
        return false;
      }
      if (checker instanceof ImplicitCastOperandTypeChecker implicitCastOperandTypeChecker) {
        List<SqlTypeFamily> families =
            IntStream.range(0, types.size())
                .mapToObj(implicitCastOperandTypeChecker::getOperandSqlTypeFamily)
                .toList();
        return validateOperands(families, types);
      }
      throw new IllegalArgumentException(
          "Currently only compositions of ImplicitCastOperandTypeChecker are supported");
    }

    @Override
    public boolean checkOperandTypes(List<RelDataType> types) {
      boolean operandCountValid =
          allowedRules.stream()
              .anyMatch(rule -> rule.getOperandCountRange().isValidCount(types.size()));
      if (!operandCountValid) {
        return false;
      }
      return allowedRules.stream().anyMatch(rule -> validateWithFamilyTypeChecker(rule, types));
    }

    @Override
    public String getAllowedSignatures() {
      StringBuilder builder = new StringBuilder();
      for (SqlOperandTypeChecker rule : allowedRules) {
        if (rule instanceof FamilyOperandTypeChecker familyOperandTypeChecker) {
          if (!builder.isEmpty()) {
            builder.append("|");
          }
          builder.append(PPLTypeChecker.getFamilySignatures(familyOperandTypeChecker));
        } else {
          throw new IllegalArgumentException(
              "Currently only compositions of FamilyOperandTypeChecker are supported");
        }
      }
      return builder.toString();
    }

    @Override
    public List<List<RelDataType>> getParameterTypes() {
      List<List<RelDataType>> parameterTypes = new ArrayList<>();
      for (SqlOperandTypeChecker rule : allowedRules) {
        if (rule instanceof FamilyOperandTypeChecker familyOperandTypeChecker) {
          parameterTypes.addAll(getRelDataTypeSignatures(familyOperandTypeChecker));
        } else {
          throw new IllegalArgumentException(
              "Currently only compositions of FamilyOperandTypeChecker are supported");
        }
      }
      return parameterTypes;
    }

    @Override
    public @Nullable List<SqlTypeFamily> matchedFamilies(List<RelDataType> types) {
      for (SqlOperandTypeChecker rule : allowedRules) {
        List<SqlTypeFamily> families = PPLTypeChecker.matchedFamilies(rule, types);
        if (families != null) {
          return families;
        }
      }
      return null;
    }
  }

  @RequiredArgsConstructor
  class PPLComparableTypeChecker implements PPLTypeChecker {
    private final SameOperandTypeChecker innerTypeChecker;

    @Override
    public boolean checkOperandTypes(List<RelDataType> types) {
      if (!innerTypeChecker.getOperandCountRange().isValidCount(types.size())) {
        return false;
      }
      // Check comparability of consecutive operands
      for (int i = 0; i < types.size() - 1; i++) {
        // TODO: Binary, Array UDT?
        // DATETIME, NUMERIC, BOOLEAN will be regarded as comparable
        // with strings in isComparable
        RelDataType type_l = types.get(i);
        RelDataType type_r = types.get(i + 1);
        // Rule out IP types from built-in comparable functions
        if (type_l instanceof ExprIPType || type_r instanceof ExprIPType) {
          return false;
        }
        if (!isComparable(type_l, type_r)) {
          return false;
        }
      }
      return true;
    }

    /**
     * Modified from {@link SqlTypeUtil#isComparable(RelDataType, RelDataType)} to
     *
     * <p>Package-private so the multi-valued-field comparison overloads in {@code
     * PPLFuncImpTable} can reuse the same comparability rules for an array's element type.
     *
     * @param type1 first type
     * @param type2 second type
     * @return true if the two types are comparable, false otherwise
     */
    static boolean isComparable(RelDataType type1, RelDataType type2) {
      if (type1.isStruct() != type2.isStruct()) {
        return false;
      }

      if (type1.isStruct()) {
        int n = type1.getFieldCount();
        if (n != type2.getFieldCount()) {
          return false;
        }
        for (Pair<RelDataTypeField, RelDataTypeField> pair :
            Pair.zip(type1.getFieldList(), type2.getFieldList())) {
          if (!isComparable(pair.left.getType(), pair.right.getType())) {
            return false;
          }
        }
        return true;
      }

      // Numeric types are comparable without the need to cast
      if (SqlTypeUtil.isNumeric(type1) && SqlTypeUtil.isNumeric(type2)) {
        return true;
      }

      ExprType exprType1 = OpenSearchTypeFactory.convertRelDataTypeToExprType(type1);
      ExprType exprType2 = OpenSearchTypeFactory.convertRelDataTypeToExprType(type2);

      if (!exprType1.shouldCast(exprType2)) {
        return true;
      }

      // If one of the arguments is of type 'ANY', return true.
      return type1.getFamily() == SqlTypeFamily.ANY || type2.getFamily() == SqlTypeFamily.ANY;
    }

    @Override
    public String getAllowedSignatures() {
      int min = innerTypeChecker.getOperandCountRange().getMin();
      int max = innerTypeChecker.getOperandCountRange().getMax();
      final String typeName = "COMPARABLE_TYPE";
      if (min == -1 || max == -1) {
        // If the range is unbounded, we cannot provide a specific signature
        return String.format("[%s...]", typeName);
      } else {
        // Generate a signature based on the min and max operand counts
        List<String> signatures = new ArrayList<>();
        // avoid enumerating too many signatures
        final int MAX_ARGS = 10;
        max = Math.min(MAX_ARGS, max);
        for (int i = min; i <= max; i++) {
          signatures.add("[" + String.join(",", Collections.nCopies(i, typeName)) + "]");
        }
        return String.join(",", signatures);
      }
    }

    @Override
    public List<List<RelDataType>> getParameterTypes() {
      // Should not be used by coercion since comparable operators don't drive type widening here.
      RelDataType anyType = OpenSearchTypeFactory.TYPE_FACTORY.createSqlType(SqlTypeName.ANY);
      return List.of(List.of(anyType, anyType));
    }
  }

  class PPLDefaultTypeChecker implements PPLTypeChecker {
    private final SqlOperandTypeChecker internal;

    public PPLDefaultTypeChecker(SqlOperandTypeChecker typeChecker) {
      internal = typeChecker;
    }

    @Override
    public boolean checkOperandTypes(List<RelDataType> types) {
      // Basic operand count validation
      if (!internal.getOperandCountRange().isValidCount(types.size())) {
        return false;
      }

      // If the internal checker is a FamilyOperandTypeChecker, use type family validation
      if (internal instanceof FamilyOperandTypeChecker familyChecker) {
        List<SqlTypeFamily> families =
            IntStream.range(0, types.size())
                .mapToObj(familyChecker::getOperandSqlTypeFamily)
                .collect(Collectors.toList());
        return validateOperands(families, types);
      }

      // For other types of checkers, we can only validate operand count
      // This is a fallback - we assume the types are valid if count is correct
      return true;
    }

    @Override
    public String getAllowedSignatures() {
      if (internal instanceof FamilyOperandTypeChecker familyChecker) {
        return getFamilySignatures(familyChecker);
      } else {
        // Generate a generic signature based on operand count range
        int min = internal.getOperandCountRange().getMin();
        int max = internal.getOperandCountRange().getMax();

        if (min == -1 || max == -1) {
          return "[ANY...]";
        } else if (min == max) {
          return "[" + String.join(",", Collections.nCopies(min, "ANY")) + "]";
        } else {
          List<String> signatures = new ArrayList<>();
          final int MAX_ARGS = 10;
          max = Math.min(MAX_ARGS, max);
          for (int i = min; i <= max; i++) {
            signatures.add("[" + String.join(",", Collections.nCopies(i, "ANY")) + "]");
          }
          return String.join("|", signatures);
        }
      }
    }

    @Override
    public List<List<RelDataType>> getParameterTypes() {
      if (internal instanceof FamilyOperandTypeChecker familyChecker) {
        return getRelDataTypeSignatures(familyChecker);
      } else {
        // For unknown type checkers, return ANY-typed signatures.
        int min = internal.getOperandCountRange().getMin();
        int max = internal.getOperandCountRange().getMax();
        RelDataType anyType = OpenSearchTypeFactory.TYPE_FACTORY.createSqlType(SqlTypeName.ANY);

        if (min == -1 || max == -1) {
          return List.of(List.of(anyType));
        } else {
          List<List<RelDataType>> parameterTypes = new ArrayList<>();
          final int MAX_ARGS = 10;
          max = Math.min(MAX_ARGS, max);
          for (int i = min; i <= max; i++) {
            parameterTypes.add(Collections.nCopies(i, anyType));
          }
          return parameterTypes;
        }
      }
    }

    @Override
    public @Nullable List<SqlTypeFamily> matchedFamilies(List<RelDataType> types) {
      return PPLTypeChecker.matchedFamilies(internal, types);
    }
  }

  /**
   * Creates a {@link PPLFamilyTypeChecker} with a fixed operand count, validating that each operand
   * belongs to its corresponding {@link SqlTypeFamily}.
   *
   * <p>The number of provided {@code families} determines the required number of operands. Each
   * operand is checked against the type family at the same position in the array.
   *
   * @param families the expected {@link SqlTypeFamily} for each operand, in order
   * @return a {@link PPLFamilyTypeChecker} that enforces the specified type families for operands
   */
  static PPLFamilyTypeChecker family(SqlTypeFamily... families) {
    return new PPLFamilyTypeChecker(families);
  }

  /** A checker for a variadic function taking at least {@code min} operands of one family. */
  static PPLRepeatFamilyTypeChecker repeat(
      int min, SqlTypeFamily family, SqlTypeFamily... castable) {
    return new PPLRepeatFamilyTypeChecker(min, family, castable);
  }

  /**
   * Wraps a Calcite {@link ImplicitCastOperandTypeChecker} (usually a {@link
   * FamilyOperandTypeChecker}) into a custom PPLTypeChecker of type {@link
   * PPLFamilyTypeCheckerWrapper}.
   *
   * <p>The allow operand count may be fixed or variable, depending on the wrapped type checker.
   *
   * @param typeChecker the Calcite type checker to wrap
   * @return a PPLTypeChecker that uses the wrapped type checker
   */
  static PPLFamilyTypeCheckerWrapper wrapFamily(ImplicitCastOperandTypeChecker typeChecker) {
    return new PPLFamilyTypeCheckerWrapper(typeChecker);
  }

  /**
   * Wraps a Calcite {@link CompositeOperandTypeChecker} into a custom {@link
   * PPLCompositeTypeChecker}.
   *
   * <p>This method requires that all rules within the provided {@code CompositeOperandTypeChecker}
   * are instances of {@link ImplicitCastOperandTypeChecker}. If any rule does not meet this
   * requirement, an {@link IllegalArgumentException} is thrown.
   *
   * <p>Additionally, if {@code checkCompositionType} is true, the method checks if the composition
   * type of the provided {@code CompositeOperandTypeChecker} is OR via reflection. If it is not, an
   * {@link IllegalArgumentException} is thrown. If the reflective access to the composition field
   * of CompositeOperandTypeChecker fails, an {@link UnsupportedOperationException} is thrown.
   *
   * @param typeChecker the Calcite {@link CompositeOperandTypeChecker} to wrap
   * @param checkCompositionType if true, checks if the composition type is OR.
   * @return a {@link PPLCompositeTypeChecker} that delegates type checking to the wrapped rules
   * @throws IllegalArgumentException if any rule is not an {@link ImplicitCastOperandTypeChecker}
   */
  static PPLCompositeTypeChecker wrapComposite(
      CompositeOperandTypeChecker typeChecker, boolean checkCompositionType)
      throws IllegalArgumentException, UnsupportedOperationException {
    if (checkCompositionType) {
      try {
        if (!isCompositionOr(typeChecker)) {
          throw new IllegalArgumentException(
              "Currently only support CompositeOperandTypeChecker with a OR composition");
        }
      } catch (ReflectiveOperationException | InaccessibleObjectException | SecurityException e) {
        throw new UnsupportedOperationException(
            String.format("Failed to check composition type of %s", typeChecker), e);
      }
    }

    for (SqlOperandTypeChecker rule : typeChecker.getRules()) {
      if (!(rule instanceof ImplicitCastOperandTypeChecker)) {
        throw new IllegalArgumentException(
            "Currently only compositions of ImplicitCastOperandTypeChecker are supported, found:"
                + rule.getClass().getName());
      }
    }
    return new PPLCompositeTypeChecker(typeChecker);
  }

  static PPLComparableTypeChecker wrapComparable(SameOperandTypeChecker typeChecker) {
    return new PPLComparableTypeChecker(typeChecker);
  }

  /**
   * Creates a {@link PPLDefaultTypeChecker} that wraps any {@link SqlOperandTypeChecker} and
   * provides basic type checking functionality when specialized PPL type checkers cannot be used.
   *
   * <p>This is a fallback wrapper that provides basic operand count validation and attempts to
   * extract type family information when possible. It should be used when other specialized PPL
   * type checkers (like {@link PPLFamilyTypeChecker}, {@link PPLCompositeTypeChecker}, etc.) are
   * not applicable.
   *
   * @param typeChecker the Calcite type checker to wrap
   * @return a {@link PPLDefaultTypeChecker} that provides basic type checking functionality
   */
  static PPLDefaultTypeChecker wrapDefault(SqlOperandTypeChecker typeChecker) {
    return new PPLDefaultTypeChecker(typeChecker);
  }

  /**
   * Create a {@link PPLTypeChecker} from a list of allowed signatures composed of {@link
   * RelDataType}. This is used for functions whose argument types include user-defined types (UDTs)
   * that don't fit any standard {@link SqlTypeFamily}.
   *
   * @param allowedSignatures a list of allowed signatures, where each signature is a list of {@link
   *     RelDataType} representing the expected types of the function arguments.
   * @return a {@link PPLTypeChecker} that checks if the operand types match any of the allowed
   *     signatures
   */
  static PPLTypeChecker wrapUDT(List<List<RelDataType>> allowedSignatures) {
    return new PPLTypeChecker() {
      @Override
      public boolean checkOperandTypes(List<RelDataType> types) {
        for (var allowedSignature : allowedSignatures) {
          if (allowedSignature.size() != types.size()) {
            continue; // Skip signatures that do not match the operand count
          }
          // Match each operand against the allowed signature using nullability-insensitive
          // equality with UDT-class-aware comparison.
          if (IntStream.range(0, allowedSignature.size())
              .allMatch(i -> typesMatch(allowedSignature.get(i), types.get(i)))) {
            return true;
          }
        }
        return false;
      }

      @Override
      public String getAllowedSignatures() {
        return PPLTypeChecker.formatSignatures(allowedSignatures);
      }

      @Override
      public List<List<RelDataType>> getParameterTypes() {
        return allowedSignatures;
      }
    };
  }

  /**
   * Compares two RelDataTypes for signature matching. Two UDTs match if they share the same {@link
   * ExprUDT} tag — comparing {@code getClass()} is unsafe because addCharsetAndCollation collapses
   * ExprDateType/ExprTimeType/ExprTimeStampType/ExprBinaryType down to ExprSqlType, so different
   * UDTs would appear equal. Plain types match by SqlTypeName.
   *
   * <p>A UDT signature also accepts the equivalent plain Calcite type. Signatures such as {@code
   * PPLOperandTypes.ANY_SCALAR} declare temporal/IP/BINARY operands as UDTs, but the analytics
   * engine builds its row types from plain Calcite types plus its own markers, which extend
   * Calcite's {@code AbstractSqlType} rather than {@link AbstractExprRelDataType}. Matching on
   * class identity alone made {@code list(<date field>)} fail with an error that listed the very
   * type it had just rejected.
   */
  private static boolean typesMatch(RelDataType expected, RelDataType actual) {
    if (expected instanceof AbstractExprRelDataType<?> expUdt
        && actual instanceof AbstractExprRelDataType<?> actUdt) {
      return expUdt.getUdt() == actUdt.getUdt();
    }
    if (expected instanceof AbstractExprRelDataType<?> expUdt) {
      return matchesPlainType(expUdt.getUdt(), actual);
    }
    if (actual instanceof AbstractExprRelDataType<?> actUdt) {
      return matchesPlainType(actUdt.getUdt(), expected);
    }
    return expected.getSqlTypeName() == actual.getSqlTypeName();
  }

  /**
   * Whether a plain Calcite type is the non-UDT spelling of {@code udt}. The UDTs themselves are
   * all VARCHAR-backed, so this maps the tag to the {@link SqlTypeName}s a backend would produce
   * for the same logical type instead of comparing backing types.
   */
  private static boolean matchesPlainType(ExprUDT udt, RelDataType plain) {
    return switch (udt) {
      case EXPR_DATE -> plain.getSqlTypeName() == SqlTypeName.DATE;
      case EXPR_TIME ->
          switch (plain.getSqlTypeName()) {
            case TIME, TIME_TZ, TIME_WITH_LOCAL_TIME_ZONE -> true;
            default -> false;
          };
      case EXPR_TIMESTAMP ->
          switch (plain.getSqlTypeName()) {
            case TIMESTAMP, TIMESTAMP_TZ, TIMESTAMP_WITH_LOCAL_TIME_ZONE -> true;
            default -> false;
          };
      // ip and binary both land as VARBINARY.
      case EXPR_IP, EXPR_BINARY -> SqlTypeName.BINARY_TYPES.contains(plain.getSqlTypeName());
    };
  }

  // Util Functions

  /**
   * Generates a list of allowed function signatures based on the provided {@link
   * FamilyOperandTypeChecker}. The signatures are generated by iterating through the operand count
   * range and collecting the corresponding type families.
   *
   * <p>If the operand count range is large, the method will limit the maximum number of signatures
   * to 10 to avoid excessive enumeration.
   *
   * @param typeChecker the {@link FamilyOperandTypeChecker} to use for generating signatures
   * @return a string representation of allowed function signatures
   */
  private static String getFamilySignatures(FamilyOperandTypeChecker typeChecker) {
    var allowedSignatures = getRelDataTypeSignatures(typeChecker);
    return formatSignatures(allowedSignatures);
  }

  private static List<List<RelDataType>> getRelDataTypeSignatures(
      FamilyOperandTypeChecker typeChecker) {
    var operandCountRange = typeChecker.getOperandCountRange();
    int min = operandCountRange.getMin();
    int max = operandCountRange.getMax();
    List<SqlTypeFamily> families = new ArrayList<>();
    for (int i = 0; i < min; i++) {
      families.add(typeChecker.getOperandSqlTypeFamily(i));
    }
    List<List<RelDataType>> allowedSignatures = new ArrayList<>(getRelDataTypeSignatures(families));

    // Avoid enumerating signatures for infinite args
    final int MAX_ARGS = 10;
    max = Math.min(max, MAX_ARGS);
    for (int i = min; i < max; i++) {
      families.add(typeChecker.getOperandSqlTypeFamily(i));
      allowedSignatures.addAll(getRelDataTypeSignatures(families));
    }
    return allowedSignatures;
  }

  /**
   * Converts a {@link SqlTypeFamily} to a list of concrete {@link RelDataType} representatives.
   * Used to enumerate allowed signatures and to drive widening in PPL coercion.
   */
  private static List<RelDataType> getRelDataTypes(SqlTypeFamily family) {
    OpenSearchTypeFactory tf = OpenSearchTypeFactory.TYPE_FACTORY;
    return switch (family) {
      case DATETIME ->
          List.of(
              tf.createUDT(ExprUDT.EXPR_TIMESTAMP),
              tf.createUDT(ExprUDT.EXPR_DATE),
              tf.createUDT(ExprUDT.EXPR_TIME));
      case TIMESTAMP -> List.of(tf.createUDT(ExprUDT.EXPR_TIMESTAMP));
      case DATE -> List.of(tf.createUDT(ExprUDT.EXPR_DATE));
      case TIME -> List.of(tf.createUDT(ExprUDT.EXPR_TIME));
      case NUMERIC ->
          List.of(tf.createSqlType(SqlTypeName.INTEGER), tf.createSqlType(SqlTypeName.DOUBLE));
      // Integer is mapped to BIGINT in family.getDefaultConcreteType
      case INTEGER -> List.of(tf.createSqlType(SqlTypeName.INTEGER));
      case ANY, IGNORE -> List.of(tf.createSqlType(SqlTypeName.ANY));
      // ARRAY of nullable ANY, matching convertExprTypeToRelDataType(ARRAY, nullable=true).
      // Calcite's default concrete type for ARRAY has a NOT NULL element, which diverges from
      // PPL semantics (see #5175: null literals must remain nullable inside an array).
      case ARRAY -> List.of(tf.createArrayType(tf.createSqlType(SqlTypeName.ANY, true), -1));
      case BINARY -> List.of(tf.createUDT(ExprUDT.EXPR_BINARY));
      case DATETIME_INTERVAL ->
          SqlTypeName.INTERVAL_TYPES.stream()
              .map(
                  type ->
                      (RelDataType)
                          tf.createSqlIntervalType(
                              new SqlIntervalQualifier(
                                  type.getStartUnit(), type.getEndUnit(), SqlParserPos.ZERO)))
              .collect(Collectors.toList());
      default -> {
        RelDataType type = family.getDefaultConcreteType(tf);
        if (type == null) {
          yield List.of(tf.createSqlType(SqlTypeName.OTHER));
        }
        yield List.of(type);
      }
    };
  }

  /**
   * Generates a list of all possible {@link RelDataType} signatures based on the provided {@link
   * SqlTypeFamily} list (cartesian product per-position).
   */
  private static List<List<RelDataType>> getRelDataTypeSignatures(List<SqlTypeFamily> families) {
    List<List<RelDataType>> perPosition =
        families.stream().map(PPLTypeChecker::getRelDataTypes).collect(Collectors.toList());
    return Lists.cartesianProduct(perPosition);
  }

  /**
   * Generates a string representation of the function signature based on the provided type
   * families. The format is a list of type families enclosed in square brackets, e.g.: "[INTEGER,
   * STRING]".
   */
  private static String getFamilySignature(List<SqlTypeFamily> families) {
    return formatSignatures(getRelDataTypeSignatures(families));
  }

  /**
   * Returns the composition of {@code typeChecker}, read reflectively from its protected field, or
   * {@code null} if the field cannot be accessed.
   */
  private static CompositeOperandTypeChecker.@Nullable Composition compositionOf(
      CompositeOperandTypeChecker typeChecker) {
    if (CompositionField.FIELD == null) {
      return null;
    }
    try {
      return (CompositeOperandTypeChecker.Composition) CompositionField.FIELD.get(typeChecker);
    } catch (ReflectiveOperationException | RuntimeException e) {
      return null;
    }
  }

  /**
   * Caches the accessible {@code CompositeOperandTypeChecker.composition} field, looked up once on
   * first use, or {@code null} if it cannot be accessed. Interfaces cannot declare private fields,
   * so the cache lives in this holder.
   */
  final class CompositionField {
    private static final @Nullable Field FIELD = lookup();

    private CompositionField() {}

    private static @Nullable Field lookup() {
      try {
        Field field = CompositeOperandTypeChecker.class.getDeclaredField("composition");
        field.setAccessible(true);
        return field;
      } catch (ReflectiveOperationException | InaccessibleObjectException | SecurityException e) {
        return null;
      }
    }
  }

  /**
   * Checks if the provided {@link CompositeOperandTypeChecker} is of type OR composition.
   *
   * <p>This method uses reflection to access the protected "composition" field of the
   * CompositeOperandTypeChecker class.
   *
   * @param typeChecker the CompositeOperandTypeChecker to check
   * @return true if the composition is OR, false otherwise
   */
  private static boolean isCompositionOr(CompositeOperandTypeChecker typeChecker)
      throws NoSuchFieldException,
          IllegalAccessException,
          InaccessibleObjectException,
          SecurityException {
    Field compositionField = CompositeOperandTypeChecker.class.getDeclaredField("composition");
    compositionField.setAccessible(true);
    CompositeOperandTypeChecker.Composition composition =
        (CompositeOperandTypeChecker.Composition) compositionField.get(typeChecker);
    return composition == CompositeOperandTypeChecker.Composition.OR;
  }

  /**
   * Renders a list of {@link RelDataType} signatures as a pipe-separated string of bracketed
   * signatures, e.g. {@code [INTEGER,STRING]|[DOUBLE,STRING]}. Each type is rendered through {@link
   * OpenSearchTypeFactory#convertRelDataTypeToExprType} so plain SQL types come out as their PPL
   * names ({@code STRING}, {@code LONG}, ...) and UDTs as their {@code ExprCoreType} names; {@code
   * UNDEFINED} (Calcite {@code NULL}/{@code ANY}) is displayed as {@code ANY}.
   */
  static String formatSignatures(List<List<RelDataType>> signatures) {
    return signatures.stream()
        .map(
            types ->
                "["
                    + types.stream()
                        .map(OpenSearchTypeFactory::convertRelDataTypeToExprType)
                        .map(t -> t == ExprCoreType.UNDEFINED ? "ANY" : t.toString())
                        .collect(Collectors.joining(","))
                    + "]")
        .collect(Collectors.joining("|"));
  }
}
