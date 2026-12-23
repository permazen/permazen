
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import io.permazen.test.TestSupport;

import org.testng.Assert;
import org.testng.annotations.Test;

public class ByteArrayEncodingTest extends TestSupport {

    private final EncodingRegistry registry = new DefaultEncodingRegistry();

    @Test
    public void testBase64MultipleOfThree() {
        final byte[] data = new byte[18];
        random.nextBytes(data);
        final Encoding<byte[]> encoding = registry.getEncoding(byte[].class);
        final String string = encoding.toString(data);
        this.log.info("encoded data: {}", string);
        final byte[] data2 = encoding.fromString(string);
        Assert.assertEquals(data, data2);
    }
}
