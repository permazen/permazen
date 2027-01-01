
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.util;

import com.google.common.base.Preconditions;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Utility methods relating to {@link NavigableSet}.
 */
public final class NavigableSets {

    private NavigableSets() {
    }

    /**
     * Create a read-only view of the intersection of {@link NavigableSet}s that have a consistent sort order.
     *
     * <p>
     * The {@linkplain NavigableSet#comparator Comparator}s of the sets must all be {@linkplain #commonComparator the same}.
     *
     * <p>
     * The returned intersection iterates efficiently: a complete iteration requires <i>O(N * M)</i> queries, where
     * <i>N</i> is the size of the smallest set, and <i>M</i> is the number of sets.
     *
     * @param sets the sets to intersect
     * @param <E> element type
     * @return the intersection of all {@code sets}
     * @throws IllegalArgumentException if the {@code sets} do not have equal {@link Comparator}s
     * @throws IllegalArgumentException if {@code sets}, or any {@link NavigableSet} therein, is null
     */
    public static <E> NavigableSet<E> intersection(Collection<? extends NavigableSet<E>> sets) {
        Preconditions.checkArgument(sets != null, "null sets");
        if (sets.isEmpty())
            return new EmptyNavigableSet<>(null);
        final Comparator<? super E> comparator = NavigableSets.commonComparator(sets);
        if (sets.stream().anyMatch(EmptyNavigableSet.class::isInstance))
            return new EmptyNavigableSet<>(comparator);
        return new IntersectionNavigableSet<>(sets, comparator);
    }

    /**
     * Create a read-only view of the intersection of {@link NavigableSet}s that have a consistent sort order.
     *
     * <p>
     * The {@linkplain NavigableSet#comparator Comparator}s of the sets must all be {@linkplain #commonComparator the same}.
     *
     * <p>
     * The returned intersection iterates efficiently: a complete iteration takes time <i>O(N * M)</i> where
     * <i>N</i> is the size of the smallest set, and <i>M</i> is the number of sets.
     *
     * @param sets the sets to intersect
     * @param <E> element type
     * @return the intersection of all {@code sets}
     * @throws IllegalArgumentException if the {@code sets} do not have equal {@link Comparator}s
     * @throws IllegalArgumentException if {@code sets}, or any {@link NavigableSet} therein, is null
     */
    @SafeVarargs
    @SuppressWarnings("varargs")
    public static <E> NavigableSet<E> intersection(NavigableSet<E>... sets) {
        Preconditions.checkArgument(sets != null, "null sets");
        return NavigableSets.<E>intersection(Arrays.asList(sets));
    }

    /**
     * Create a read-only view of the union of {@link NavigableSet}s that have a consistent sort order.
     *
     * <p>
     * The {@linkplain NavigableSet#comparator Comparator}s of the sets must all be {@linkplain #commonComparator the same}.
     *
     * @param sets the sets to union
     * @param <E> element type
     * @return the union of all {@code sets}
     * @throws IllegalArgumentException if the {@code sets} do not have equal {@link Comparator}s
     * @throws IllegalArgumentException if {@code sets}, or any {@link NavigableSet} therein, is null
     */
    public static <E> NavigableSet<E> union(Collection<? extends NavigableSet<E>> sets) {
        Preconditions.checkArgument(sets != null, "null sets");
        if (sets.isEmpty())
            return new EmptyNavigableSet<>(null);
        final Comparator<? super E> comparator = NavigableSets.commonComparator(sets);
        final List<? extends NavigableSet<E>> nonEmptySets = sets.stream()
          .filter(set -> !(set instanceof EmptyNavigableSet))
          .collect(Collectors.toList());
        switch (nonEmptySets.size()) {
        case 0:
            return new EmptyNavigableSet<>(comparator);
        case 1:
            return Collections.unmodifiableNavigableSet(nonEmptySets.get(0));
        default:
            return new UnionNavigableSet<>(nonEmptySets, comparator);
        }
    }

    /**
     * Create a read-only view of the union of {@link NavigableSet}s that have a consistent sort order.
     *
     * <p>
     * The {@linkplain NavigableSet#comparator Comparator}s of the sets must all be {@linkplain #commonComparator the same}.
     *
     * @param sets the sets to union
     * @param <E> element type
     * @return the union of all {@code sets}
     * @throws IllegalArgumentException if the {@code sets} do not have equal {@link Comparator}s
     * @throws IllegalArgumentException if {@code sets}, or any {@link NavigableSet} therein, is null
     */
    @SafeVarargs
    @SuppressWarnings("varargs")
    public static <E> NavigableSet<E> union(NavigableSet<E>... sets) {
        Preconditions.checkArgument(sets != null, "null sets");
        return NavigableSets.<E>union(Arrays.asList(sets));
    }

    /**
     * Create a read-only view of the difference of two {@link NavigableSet}s that have a consistent sort order.
     * That is, a set containing all elements contained in the first set but not the second.
     *
     * <p>
     * The {@linkplain NavigableSet#comparator Comparator}s of the sets must all be {@linkplain #commonComparator the same}.
     *
     * @param set1 original set
     * @param set2 set of elements to exclude from {@code set1}
     * @param <E> element type
     * @return the difference of {@code set1} and {@code set2}
     * @throws IllegalArgumentException if the {@code set1} and {@code set2} do not have equal {@link Comparator}s
     * @throws IllegalArgumentException if either parameter is is null
     */
    public static <E> NavigableSet<E> difference(NavigableSet<E> set1, NavigableSet<E> set2) {
        final Comparator<? super E> comparator = NavigableSets.commonComparator(Arrays.asList(set1, set2));
        if (set1 instanceof EmptyNavigableSet || set2 instanceof EmptyNavigableSet)
            return Collections.unmodifiableNavigableSet(set1);
        return new DifferenceNavigableSet<>(set1, set2, comparator);
    }

    /**
     * Create a read-only view of the symmetric difference of two {@link NavigableSet}s that have a consistent sort order.
     * That is, the set containing all elements contained in the first set or the second set, but not in both sets.
     *
     * <p>
     * The {@linkplain NavigableSet#comparator Comparator}s of the sets must all be {@linkplain #commonComparator the same}.
     *
     * @param set1 first set
     * @param set2 second set
     * @param <E> element type
     * @return the symmetric difference of {@code set1} and {@code set2}
     * @throws IllegalArgumentException if the {@code set1} and {@code set2} do not have equal {@link Comparator}s
     * @throws IllegalArgumentException if either parameter is is null
     */
    public static <E> NavigableSet<E> symmetricDifference(NavigableSet<E> set1, NavigableSet<E> set2) {
        if (set1 instanceof EmptyNavigableSet)
            return Collections.unmodifiableNavigableSet(set2);
        if (set2 instanceof EmptyNavigableSet)
            return Collections.unmodifiableNavigableSet(set1);
        return NavigableSets.difference(NavigableSets.union(set1, set2), NavigableSets.intersection(set1, set2));
    }

    /**
     * Create a {@link NavigableSet} containing a single element and natural ordering.
     *
     * @param value singleton value
     * @param <E> element type
     * @return singleton set
     * @throws IllegalArgumentException if {@code value} is null or
     *  {@code value}'s class has no natural ordering (i.e., does not implement {@link Comparable})
     */
    public static <E> NavigableSet<E> singleton(E value) {
        return NavigableSets.<E>singleton(null, value);
    }

    /**
     * Create a {@link NavigableSet} containing a single element.
     *
     * @param comparator comparator, or null for natural ordering
     * @param value singleton value (possibly null)
     * @param <E> element type
     * @return singleton set
     * @throws IllegalArgumentException if {@code comparator} is null and either {@code value} is null or
     *  {@code value}'s class has no natural ordering (i.e., does not implement {@link Comparable})
     */
    public static <E> NavigableSet<E> singleton(Comparator<? super E> comparator, E value) {
        return new SingletonNavigableSet<>(comparator, value);
    }

    /**
     * Create an empty {@link NavigableSet}.
     * The returned set's {@link NavigableSet#comparator comparator()} method will return null.
     *
     * @param <E> element type
     * @return empty set
     */
    public static <E> NavigableSet<E> empty() {
        return NavigableSets.<E>empty(null);
    }

    /**
     * Create an empty {@link NavigableSet} with a specified {@link Comparator}.
     *
     * @param comparator comparator, or null for natural ordering
     * @param <E> element type
     * @return empty set
     */
    public static <E> NavigableSet<E> empty(Comparator<? super E> comparator) {
        return new EmptyNavigableSet<>(comparator);
    }

    /**
     * Return the given {@link Comparator}, or natural order {@link Comparator} if the given {@link Comparator} is null,
     * optionally reversed.
     *
     * @param comparator comparator, or null for natural ordering
     * @param reversed whether to return a reversed {@link Comparator}
     * @param <T> compared type
     * @return a non-null {@link Comparator}
     */
    @SuppressWarnings("unchecked")
    static <T> Comparator<T> getComparator(Comparator<T> comparator, boolean reversed) {
        if (comparator == null)
            comparator = (Comparator<T>)Comparator.naturalOrder();
        return reversed ? comparator.reversed() : comparator;
    }

    /**
     * Return the given {@link Comparator}, or natural order {@link Comparator} if the given {@link Comparator} is null.
     *
     * @param comparator comparator, or null for natural ordering
     * @param <T> compared type
     * @return a non-null {@link Comparator}
     */
    @SuppressWarnings("unchecked")
    static <T> Comparator<T> comparatorOrNatural(Comparator<T> comparator) {
        return NavigableSets.getComparator(comparator, false);
    }

    /**
     * Verify that the given sets all have the same (possibly null) {@link Comparator} and return it,
     * or else throw an exception if the {@link Comparator}s differ.
     *
     * <p>
     * Two (possibly null) {@link Comparator}s are considered the "same" if they are both null,
     * equal according to {@link Object#equals}, or they both sort naturally, where the latter
     * condition is determined by any of the following:
     * <ul>
     *  <li>The {@link Comparator} is null
     *  <li>The {@link Comparator} is equal to the return value from {@link Comparator#naturalOrder}
     *  <li>The {@link Comparator} implements {@link NaturalSortAware} and {@link NaturalSortAware#sortsNaturally sortsNaturally()}
     * </ul>
     *
     * @param sets non-empty collection of {@link NavigableSet}
     * @return the {@link Comparator} from the first set (possibly null)
     * @throws IllegalArgumentException if the {@code sets} do not have equal {@link Comparator}s
     * @throws IllegalArgumentException if {@code sets} is empty
     * @throws IllegalArgumentException if {@code sets}, or any {@link NavigableSet} therein, is null
     */
    public static <E> Comparator<? super E> commonComparator(Collection<? extends NavigableSet<E>> sets) {

        // Sanity check
        Preconditions.checkArgument(sets != null, "null sets");

        // Grab the first comparator and then verify all the others are consistent with it,
        // but prefer a later comparator that supports nulls over a first one that doesn't.
        try (CloseableIterator<? extends NavigableSet<E>> i = CloseableIterator.wrap(sets.iterator())) {
            Comparator<? super E> c1 = null;
            boolean haveComparator = false;
            while (i.hasNext()) {
                final NavigableSet<E> set = i.next();
                Preconditions.checkArgument(set != null, "null set");
                final Comparator<? super E> c2 = set.comparator();
                if (!haveComparator) {
                    c1 = c2;
                    haveComparator = true;
                    continue;
                }
                if (NavigableSets.sameComparatorNonNull(c1, c2, true)) {
                    final boolean supportsNull1 = NavigableSets.supportsNull(c1);
                    final boolean supportsNull2 = NavigableSets.supportsNull(c2);
                    if (!supportsNull2)
                        continue;
                    if (!supportsNull1) {
                        c1 = c2;
                        continue;
                    }
                    if (NavigableSets.sortsNullLast(c1) && NavigableSets.sortsNullLast(c2))
                        continue;
                }
                throw new IllegalArgumentException(String.format("sets have unequal comparators: %s != %s", c1, c2));
            }
            Preconditions.checkArgument(haveComparator, "empty sets");
            return c1;
        }
    }

    // Try hard to find out if the given comparators sort non-null values the same, where null means "sorts naturally"
    private static boolean sameComparatorNonNull(Comparator<?> c1, Comparator<?> c2, boolean tryReversed) {
        if (Objects.equals(c1, c2))
            return true;
        if (NavigableSets.sortsNaturally(c1) && NavigableSets.sortsNaturally(c2))
            return true;
        if (tryReversed
          && c1 != null
          && c2 != null
          && NavigableSets.sameComparatorNonNull(c1.reversed(), c2.reversed(), false))
            return true;
        return false;
    }

    private static boolean sortsNaturally(Comparator<?> comparator) {
        return comparator == null
          || (comparator instanceof NaturalSortAware<?> sortAware && sortAware.sortsNaturally())
          || comparator.equals(Comparator.naturalOrder());
    }

    private static boolean supportsNull(Comparator<?> comparator) {
        return comparator instanceof NaturalSortAware<?> sortAware && sortAware.supportsNull();
    }

    private static boolean sortsNullLast(Comparator<?> comparator) {
        return comparator instanceof NaturalSortAware<?> sortAware && sortAware.sortsNullLast();
    }
}
