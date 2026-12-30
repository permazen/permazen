
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Converter;

import io.permazen.tuple.Tuple4;

import java.util.LongSummaryStatistics;

/**
 * Non-null {@link LongSummaryStatistics} type.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 *
 * <p>
 * Instances are ordered by sum, count, min, max.
 */
public class LongSummaryStatisticsEncoding extends Concat4Encoding<LongSummaryStatistics, Long, Long, Long, Long> {

    private static final long serialVersionUID = -1637830934776137662L;
    private static final Converter<LongSummaryStatistics, Tuple4<Long, Long, Long, Long>> CONVERTER
      = ConvertedEncoding.converterFrom(LongSummaryStatisticsEncoding::toTuple, LongSummaryStatisticsEncoding::toValue);

// Constructor

    public LongSummaryStatisticsEncoding() {
        super(LongSummaryStatistics.class,
          new LongEncoding(null),
          new LongEncoding(null),
          new LongEncoding(null),
          new LongEncoding(null),
          LongSummaryStatisticsEncoding.CONVERTER);
    }

// Conversion

    private static Tuple4<Long, Long, Long, Long> toTuple(LongSummaryStatistics value) {
        return new Tuple4<>(value.getSum(), value.getCount(), value.getMin(), value.getMax());
    }

    private static LongSummaryStatistics toValue(Tuple4<Long, Long, Long, Long> tuple) {
        return new LongSummaryStatistics(tuple.getValue2(), tuple.getValue3(), tuple.getValue4(), tuple.getValue1());
    }
}
