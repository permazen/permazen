
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import java.util.regex.Pattern;

/**
 * Non-null {@link Pattern} encoding.
 *
 * <p>
 * Null values are not supported by this class.
 *
 * <p>
 * <b>Note:</b> equality is defined by this encoder as having exactly equal flags and pattern strings.
 * This is not consistent with the method {@link Pattern#equals Pattern.equals()}, which is not implemented
 * and therefore defaults to object identity.
 */
public class PatternEncoding extends Concat2Encoding<Pattern, String, Integer> {

    private static final long serialVersionUID = 1371385730897778758L;

    public PatternEncoding() {
        super(Pattern.class, new StringEncoding(), new UnsignedIntEncoding(), Pattern::toString, Pattern::flags, Pattern::compile);
    }
}
