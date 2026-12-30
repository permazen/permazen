
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Converter;

import io.permazen.tuple.Tuple2;

/**
 * Support superclass for non-null {@link Encoding}s of values that can be decomposed into two component values.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 *
 * @param <T> this encoding's value type
 * @param <V1> first tuple value type
 * @param <V2> second tuple value type
 */
public abstract class Concat2Encoding<T, V1, V2> extends ConvertedEncoding<T, Tuple2<V1, V2>> {

    private static final long serialVersionUID = -7395218884659436173L;

    /**
     * Constructor.
     *
     * @param type Java type for this encoding's values
     * @param encoding1 first value encoding
     * @param encoding2 second value encoding
     * @param converter tuple converter
     * @throws IllegalArgumentException if any parameter is null
     */
    protected Concat2Encoding(Class<T> type,
      Encoding<V1> encoding1, Encoding<V2> encoding2, Converter<T, Tuple2<V1, V2>> converter) {
        super(null, type, new Tuple2Encoding<>(encoding1, encoding2), converter);
    }

    @SuppressWarnings("unchecked")
    public Tuple2Encoding<V1, V2> getTuple2Encoding() {
        return (Tuple2Encoding<V1, V2>)this.delegate;
    }
}
