/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.executor;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A cancellation that is cancelled only for one checkpoint: when a given method checks it, and, if
 * set, only while another given method is on the stack. A canary test runs a real query with it and
 * expects {@link #failure}: if an upgrade of Calcite or ANTLR stops calling the checkpoint, the
 * query no longer fails and the test does.
 */
public final class CancelledAt implements QueryCancellation {

  /** The failure the checkpoint throws. */
  public static final class Cancelled extends RuntimeException {
    Cancelled(String checkpoint) {
      super("cancelled at " + checkpoint);
    }
  }

  private final String callerClass;
  private final String callerMethod;
  private final String underClass;
  private final String underMethod;
  private final Cancelled failure;
  private final AtomicInteger hits = new AtomicInteger();

  private CancelledAt(String callerClass, String callerMethod, String underClass, String under) {
    this.callerClass = callerClass;
    this.callerMethod = callerMethod;
    this.underClass = underClass;
    this.underMethod = under;
    this.failure =
        new Cancelled(
            callerClass + "." + callerMethod + (underClass == null ? "" : " under " + underClass));
  }

  /** Cancelled when {@code method} of {@code owner}, or a lambda in it, checks. */
  public static CancelledAt caller(String owner, String method) {
    return new CancelledAt(owner, method, null, null);
  }

  /** Cancelled when {@code method} of {@code owner}, or a lambda in it, checks. */
  public static CancelledAt caller(Class<?> owner, String method) {
    return caller(owner.getName(), method);
  }

  /** As this, but only while {@code method} of {@code owner} is on the stack. */
  public CancelledAt under(String owner, String method) {
    return new CancelledAt(callerClass, callerMethod, owner, method);
  }

  /** As this, but only while {@code method} of {@code owner} is on the stack. */
  public CancelledAt under(Class<?> owner, String method) {
    return under(owner.getName(), method);
  }

  /** How often the checkpoint fired. */
  public int hits() {
    return hits.get();
  }

  /** The failure the checkpoint throws, the same object each time. */
  public Cancelled cancelled() {
    return failure;
  }

  @Override
  public RuntimeException failure() {
    boolean hit =
        StackWalker.getInstance()
            .walk(
                frames -> {
                  var outside =
                      frames
                          .dropWhile(
                              f ->
                                  f.getClassName().equals(CancelledAt.class.getName())
                                      || f.getClassName().equals(QueryCancellation.class.getName()))
                          .iterator();
                  if (!outside.hasNext()) {
                    return false;
                  }
                  StackWalker.StackFrame caller = outside.next();
                  if (!matches(caller, callerClass, callerMethod)) {
                    return false;
                  }
                  if (underClass == null) {
                    return true;
                  }
                  while (outside.hasNext()) {
                    if (matches(outside.next(), underClass, underMethod)) {
                      return true;
                    }
                  }
                  return false;
                });
    if (hit) {
      hits.incrementAndGet();
      return failure;
    }
    return null;
  }

  private static boolean matches(StackWalker.StackFrame frame, String owner, String method) {
    String name = frame.getMethodName();
    return frame.getClassName().equals(owner)
        && (name.equals(method) || name.startsWith("lambda$" + method + "$"));
  }

  /** The {@link Cancelled} in {@code t}'s cause chain, if any. */
  public static Optional<Cancelled> in(Throwable t) {
    for (int depth = 0; t != null && depth < 64; depth++, t = t.getCause()) {
      if (t instanceof Cancelled cancelled) {
        return Optional.of(cancelled);
      }
    }
    return Optional.empty();
  }
}
