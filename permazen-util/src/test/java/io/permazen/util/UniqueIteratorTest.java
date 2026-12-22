
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.util;

import io.permazen.test.TestSupport;

import java.util.ArrayList;
import java.util.List;

import org.testng.Assert;
import org.testng.annotations.Test;

public class UniqueIteratorTest extends TestSupport {

    @Test
    public void testUniqueIterator() {
        final List<Integer> original = List.of(1, 2, 2, 3, 3, 3, 4, 6, 8, 8, 10);
        final ArrayList<Integer> unique = new ArrayList<>();
        try (UniqueIterator<Integer> i = new UniqueIterator<>(original.iterator())) {
            while (i.hasNext())
                unique.add(i.next());
        }
        Assert.assertEquals(unique, List.of(1, 2, 3, 4, 6, 8, 10));
    }
}
