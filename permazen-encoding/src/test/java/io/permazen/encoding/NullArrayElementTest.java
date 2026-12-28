
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import io.permazen.test.TestSupport;

import org.testng.annotations.Test;

public class NullArrayElementTest extends TestSupport {

    private final EncodingRegistry registry = new DefaultEncodingRegistry();

    @Test
    public void testNullElement() {
        final Encoding<int[]> encoding = registry.getEncoding(int[].class);
        try {
            encoding.fromString("[ \"123\", null, \"456\" ]");
            throw new AssertionError("expected exception");
        } catch (IllegalArgumentException e) {
            this.log.info("got expected {}", e.toString());
        }
    }
}
