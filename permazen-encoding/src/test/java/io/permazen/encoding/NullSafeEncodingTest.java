
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import io.permazen.test.TestSupport;
import io.permazen.util.NavigableSets;

import java.util.NavigableSet;
import java.util.TreeSet;

import org.testng.annotations.Test;

public class NullSafeEncodingTest extends TestSupport {

    @Test
    public void testValidate() {
        final NullSafeEncoding<Integer> encoding = new NullSafeEncoding<>(null, new UnsignedIntEncoding());
        try {
            encoding.validate(-123);
            throw new AssertionError("expected exception");
        } catch (IllegalArgumentException e) {
            this.log.info("got expected {}", e.toString());
        }
    }

    @Test
    public void testNullComparator() {
        final NavigableSet<Integer> s1 = new TreeSet<>();
        s1.add(1);
        s1.add(3);
        s1.add(5);
        final NavigableSet<Integer> s2 = new TreeSet<>(new NullSafeEncoding<>(null, new UnsignedIntEncoding()));
        s2.add(2);
        s2.add(4);
        s2.add(6);
        s2.add(null);
        final NavigableSet<Integer> s3 = NavigableSets.union(s1, s2);
        s3.forEach(i -> { });
    }
}
