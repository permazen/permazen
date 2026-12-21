
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.util;

import com.google.common.base.Preconditions;

import java.util.Comparator;
import java.util.Objects;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.function.Consumer;

/**
 * A {@link Spliterator} for object arrays when the elements are sorted according to some {@link Comparator}.
 *
 * @param <T> element type
 */
public final class ArraySpliterators<T> {

    private ArraySpliterators() {
    }

    /**
     * Create a {@link Spliterator} from an array whose elements are sorted according to the given {@link Comparator}.
     *
     * @param array element array
     * @param comparator element ordering, or null for natural ordering
     * @throws IllegalArgumentException if {@code array} is null
     */
    public static <T> Spliterator<T> ofSorted(T[] array, Comparator<? super T> comparator) {
        Preconditions.checkArgument(array != null, "null array");
        return ArraySpliterators.ofSorted(array, 0, array.length, comparator);
    }

    /**
     * Create a {@link Spliterator} from an array range whose elements are sorted according to the given {@link Comparator}.
     *
     * @param array element array
     * @param minIndex minimum array index (inclusive)
     * @param maxIndex maximum array index (exclusive)
     * @param comparator element ordering, or null for natural ordering
     * @throws IllegalArgumentException if {@code array} is null
     * @throws IndexOutOfBoundsException if either index is invalid
     */
    public static <T> Spliterator<T> ofSorted(T[] array, int minIndex, int maxIndex, Comparator<? super T> comparator) {
        return new ArraySpliterator<>(array, minIndex, maxIndex, comparator,
          Spliterator.ORDERED | Spliterator.SORTED | Spliterator.IMMUTABLE);
    }

    /**
     * Create a {@link Spliterator} from an array whose elements are both distinct and sorted according to
     * the given {@link Comparator}, i.e., monotonically increasing.
     *
     * @param array element array
     * @param comparator element ordering, or null for natural ordering
     * @throws IllegalArgumentException if {@code array} is null
     */
    public static <T> Spliterator<T> ofIncreasing(T[] array, Comparator<? super T> comparator) {
        Preconditions.checkArgument(array != null, "null array");
        return ArraySpliterators.ofIncreasing(array, 0, array.length, comparator);
    }

    /**
     * Create a {@link Spliterator} from an array range whose elements are both distinct and sorted according to
     * the given {@link Comparator}, i.e., monotonically increasing.
     *
     * @param array element array
     * @param minIndex minimum array index (inclusive)
     * @param maxIndex maximum array index (exclusive)
     * @param comparator element ordering, or null for natural ordering
     * @throws IllegalArgumentException if {@code array} is null
     * @throws IndexOutOfBoundsException if either index is invalid
     */
    public static <T> Spliterator<T> ofIncreasing(T[] array, int minIndex, int maxIndex, Comparator<? super T> comparator) {
        return new ArraySpliterator<>(array, minIndex, maxIndex, comparator,
          Spliterator.ORDERED | Spliterator.SORTED | Spliterator.IMMUTABLE | Spliterator.DISTINCT);
    }

// ArraySpliterator

    @SuppressWarnings("serial")
    private static final class ArraySpliterator<T> implements Spliterator<T> {

        private final Spliterator<T> delegate;
        private final Comparator<? super T> comparator;

    // Constructor

        ArraySpliterator(T[] array, int minIndex, int maxIndex, Comparator<? super T> comparator, int characteristics) {
            this(ArraySpliterator.newDelegate(array, minIndex, maxIndex, characteristics), comparator);
        }

        ArraySpliterator(Spliterator<T> delegate, Comparator<? super T> comparator) {
            Preconditions.checkArgument(delegate != null, "null delegate");
            this.delegate = delegate;
            this.comparator = comparator;
        }

        private static <T> Spliterator<T> newDelegate(T[] array, int minIndex, int maxIndex, int characteristics) {
            Preconditions.checkArgument(array != null, "null array");
            Objects.checkFromToIndex(minIndex, maxIndex, array.length);
            return Spliterators.spliterator(array, minIndex, maxIndex, characteristics);
        }

        @Override
        public boolean tryAdvance(Consumer<? super T> action) {
            return this.delegate.tryAdvance(action);
        }

        @Override
        public void forEachRemaining(Consumer<? super T> action) {
            this.delegate.forEachRemaining(action);
        }

        @Override
        public Spliterator<T> trySplit() {
            final Spliterator<T> prefix = this.delegate.trySplit();
            return prefix != null ? new ArraySpliterator<>(prefix, this.comparator) : null;
        }

        @Override
        public long estimateSize() {
            return this.delegate.estimateSize();
        }

        @Override
        public long getExactSizeIfKnown() {
            return this.delegate.getExactSizeIfKnown();
        }

        @Override
        public int characteristics() {
            return this.delegate.characteristics();
        }

        @Override
        public Comparator<? super T> getComparator() {
            return this.comparator;
        }
    }
}
