
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.util;

import com.google.common.collect.Iterators;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.NavigableSet;

/**
 * Provides a read-only view of the union of two or more {@link NavigableSet}s.
 */
class UnionNavigableSet<E> extends AbstractMultiNavigableSet<E> {

    /**
     * Constructor for when there are no bounds.
     *
     * @param sets sets to be combined; assumed to not be null and to not contain any null values
     * @param comparator common comparator
     */
    UnionNavigableSet(Collection<? extends NavigableSet<E>> sets, Comparator<? super E> comparator) {
        this(sets, comparator, Bounds.full());
    }

    /**
     * Internal constructor.
     *
     * @param sets sets to be combined; assumed to not be null and to not contain any null values
     * @param comparator common comparator
     * @param bounds range restriction
     * @throws IllegalArgumentException if {@code bounds} is null
     */
    UnionNavigableSet(Collection<? extends NavigableSet<E>> sets, Comparator<? super E> comparator, Bounds<E> bounds) {
        super(sets, comparator, bounds);
    }

    @Override
    protected NavigableSet<E> createSubSet(boolean reverse, Bounds<E> newBounds, List<NavigableSet<E>> newList) {
        final Comparator<? super E> newComparator = this.getComparator(reverse);
        newList.removeIf(EmptyNavigableSet.class::isInstance);
        if (newList.isEmpty())
            return new EmptyNavigableSet<>(newComparator, newBounds);
        return new UnionNavigableSet<>(newList, newComparator, newBounds);
    }

    @Override
    public boolean isEmpty() {
        for (NavigableSet<E> set : this.list) {
            if (!set.isEmpty())
                return false;
        }
        return true;
    }

    @Override
    public boolean contains(Object obj) {
        for (NavigableSet<E> set : this.list) {
            if (set.contains(obj))
                return true;
        }
        return false;
    }

    @Override
    public CloseableIterator<E> iterator() {

        // Get the common comparator
        final Comparator<? super E> comparator = this.getComparator(false);

        // Get the iterators for each set
        final ArrayList<Iterator<E>> iterators = new ArrayList<>(this.list.size());
        for (NavigableSet<E> set : this.list)
            iterators.add(set.iterator());

        // Create a closer for them
        final AutoCloseable closer = () -> {
            for (Iterator<E> iterator : iterators) {
                if (iterator instanceof CloseableIterator<E> closeable)
                    closeable.close();
            }
        };

        // Create a merged iterator
        final Iterator<E> mergedIterator = Iterators.mergeSorted(iterators, comparator);

        // Wrap it so when closed it will close the iterators in the list
        final CloseableIterator<E> closeableMergedIterator = CloseableIterator.wrap(mergedIterator, closer);

        // Squeeze out duplicates
        return new UniqueIterator<E>(closeableMergedIterator, comparator);
    }
}
