
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Converter;

import io.permazen.tuple.Tuple2;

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
    private static final Converter<Pattern, Tuple2<String, Integer>> CONVERTER
      = ConvertedEncoding.converterFrom(PatternEncoding::toTuple, PatternEncoding::toValue);

// Constructor

    public PatternEncoding() {
        super(Pattern.class, new StringEncoding(), new UnsignedIntEncoding(), PatternEncoding.CONVERTER);
    }

// Conversion

    private static Tuple2<String, Integer> toTuple(Pattern value) {
        return new Tuple2<>(value.toString(), value.flags());
    }

    private static Pattern toValue(Tuple2<String, Integer> tuple) {
        return Pattern.compile(tuple.getValue1(), tuple.getValue2());
    }
}
