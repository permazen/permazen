
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.util;

import io.permazen.test.TestSupport;

import java.util.List;
import java.util.NavigableSet;
import java.util.TreeSet;

import org.testng.Assert;
import org.testng.annotations.Test;

public class NavigableSetsTest extends TestSupport {

    @Test
    public void testSubSetReverse() {
        final NavigableSet<Integer> s0 = new TreeSet<>();
        s0.add(1);
        s0.add(3);
        s0.add(5);
        s0.add(7);
        s0.add(9);
        final NavigableSet<Integer> s1 = s0.subSet(3, true, 7, true);
        final NavigableSet<Integer> s2 = new TreeSet<>();
        s2.add(1);
        s2.add(9);
        final NavigableSet<Integer> sub = NavigableSets.union(s1, s2).subSet(2, true, 8, true);
        final NavigableSet<Integer> sub2 = sub.descendingSet();
        final List<Integer> list = List.of(sub2.toArray(new Integer[0]));
        Assert.assertEquals(list, List.of(7, 5, 3));
    }
}
