
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.util;

import java.util.Comparator;

/**
 * Implemented by {@link Comparator} classes that wish to declare whether (a) nulls are supported and
 * (b) whether their ordering is consistent with the target Java type's natural ordering (if any).
 *
 * @param <T> the type of objects that may be compared by this comparator
 */
public interface NaturalSortAware<T> extends Comparator<T> {

    /**
     * Determine if this instance sorts Java instances in their natural order.
     *
     * <p>
     * This method should return true only if all of the following are true:
     * <ul>
     *  <li>Type {@code T} has a natural ordering (i.e., {@code T} itself implements {@link Comparable}).
     *  <li>The ordering implied by this class's {@link Comparator#compare compare()} method is identical
     *      the "natural ordering" implied by {@code T}'s {@link Comparable#compareTo compareTo()} method.
     * </ul>
     *
     * <p>
     * Note that the "natural ordering" is not well-defined for null values, that is, you can't invoke
     * {@link Comparable#compareTo compareTo()} on a null reference. The behavior of this class with
     * respect to null values is captured separately by {@link #supportsNull} and {@link #sortsNullLast}.
     *
     * @return true if this instance orders non-null Java values in their natural order
     */
    boolean sortsNaturally();

    /**
     * Determine whether this class's {@link Comparator#compare compare()} method supports null values.
     *
     * @return true if {@link #compare} supports null arguments
     */
    boolean supportsNull();

    /**
     * Determine whether this class's {@link Comparator#compare compare()} method sorts null values last.
     *
     * @return true if {@link #compare} supports null arguments and sorts them last
     */
    boolean sortsNullLast();
}
