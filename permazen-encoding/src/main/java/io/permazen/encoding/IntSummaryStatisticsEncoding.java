
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Converter;

import io.permazen.tuple.Tuple4;

import java.util.IntSummaryStatistics;

/**
 * Non-null {@link IntSummaryStatistics} type.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 *
 * <p>
 * Note: values that can't be round-tripped through
 * {@link IntSummaryStatistics#IntSummaryStatistics(long, int, int, long)} are not supported.
 *
 * <p>
 * Instances are ordered by sum, count, min, max.
 */
public class IntSummaryStatisticsEncoding extends Concat4Encoding<IntSummaryStatistics, Long, Long, Integer, Integer> {

    private static final long serialVersionUID = -1637830934776137662L;
    private static final Converter<IntSummaryStatistics, Tuple4<Long, Long, Integer, Integer>> CONVERTER
      = ConvertedEncoding.converterFrom(IntSummaryStatisticsEncoding::toTuple, IntSummaryStatisticsEncoding::toValue);

// Constructor

    public IntSummaryStatisticsEncoding() {
        super(IntSummaryStatistics.class,
          new LongEncoding(null),
          new LongEncoding(null),
          new IntegerEncoding(null),
          new IntegerEncoding(null),
          IntSummaryStatisticsEncoding.CONVERTER);
    }

// Conversion

    private static Tuple4<Long, Long, Integer, Integer> toTuple(IntSummaryStatistics value) {
        return new Tuple4<>(value.getSum(), value.getCount(), value.getMin(), value.getMax());
    }

    private static IntSummaryStatistics toValue(Tuple4<Long, Long, Integer, Integer> tuple) {
        return new IntSummaryStatistics(tuple.getValue2(), tuple.getValue3(), tuple.getValue4(), tuple.getValue1());
    }

// Encoding

    @Override
    public IntSummaryStatistics validate(Object obj) {
        final IntSummaryStatistics value = super.validate(obj);
        try {
            new IntSummaryStatistics(value.getCount(), value.getMin(), value.getMax(), value.getSum());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(String.format("unsupported value of type %s", obj.getClass().getName()), e);
        }
        return value;
    }
}
