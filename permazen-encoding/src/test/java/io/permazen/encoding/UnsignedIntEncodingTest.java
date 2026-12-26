
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import io.permazen.test.TestSupport;

import org.testng.annotations.Test;

public class UnsignedIntEncodingTest extends TestSupport {

    @Test
    public void testValidate() {
        final UnsignedIntEncoding encoding =  new UnsignedIntEncoding();
        try {
            encoding.validate(-123);
            throw new AssertionError("expected exception");
        } catch (IllegalArgumentException e) {
            this.log.info("got expected {}", e.toString());
        }
        try {
            encoding.validate(null);
            throw new AssertionError("expected exception");
        } catch (IllegalArgumentException e) {
            this.log.info("got expected {}", e.toString());
        }
    }

    @Test
    public void testFromString() {
        final UnsignedIntEncoding encoding =  new UnsignedIntEncoding();
        try {
            encoding.fromString("-123");
            throw new AssertionError("expected exception");
        } catch (IllegalArgumentException e) {
            this.log.info("got expected {}", e.toString());
        }
    }

    @Test
    public void testToString() {
        final UnsignedIntEncoding encoding =  new UnsignedIntEncoding();
        try {
            encoding.toString(-123);
            throw new AssertionError("expected exception");
        } catch (IllegalArgumentException e) {
            this.log.info("got expected {}", e.toString());
        }
    }
}
