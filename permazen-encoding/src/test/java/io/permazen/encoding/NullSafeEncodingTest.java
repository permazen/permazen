
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import io.permazen.test.TestSupport;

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
}
