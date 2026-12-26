
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import io.permazen.test.TestSupport;
import io.permazen.tuple.Tuple2;

import org.testng.annotations.Test;

public class TupleEncodingTest extends TestSupport {

    @Test
    public void testValidate() {
        final UnsignedIntEncoding unsignedIntEncoding = new UnsignedIntEncoding();
        final Tuple2Encoding<Integer, Integer> encoding = new Tuple2Encoding<>(unsignedIntEncoding, unsignedIntEncoding);
        try {
            encoding.validate(new Tuple2<Integer, Integer>(-123, 0));
            throw new AssertionError("expected exception");
        } catch (IllegalArgumentException e) {
            this.log.info("got expected {}", e.toString());
        }
    }
}
