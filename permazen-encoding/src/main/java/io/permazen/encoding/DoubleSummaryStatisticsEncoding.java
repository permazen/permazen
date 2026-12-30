
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Converter;

import io.permazen.tuple.Tuple4;

import java.util.DoubleSummaryStatistics;

/**
 * Non-null {@link DoubleSummaryStatistics} type.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 *
 * <p>
 * Instances are ordered by sum, count, min, max.
 */
public class DoubleSummaryStatisticsEncoding extends Concat4Encoding<DoubleSummaryStatistics, Double, Long, Double, Double> {

    private static final long serialVersionUID = -1637830934776137662L;
    private static final Converter<DoubleSummaryStatistics, Tuple4<Double, Long, Double, Double>> CONVERTER
      = ConvertedEncoding.converterFrom(DoubleSummaryStatisticsEncoding::toTuple, DoubleSummaryStatisticsEncoding::toValue);

// Constructor

    public DoubleSummaryStatisticsEncoding() {
        super(DoubleSummaryStatistics.class,
          new DoubleEncoding(null),
          new LongEncoding(null),
          new DoubleEncoding(null),
          new DoubleEncoding(null),
          DoubleSummaryStatisticsEncoding.CONVERTER);
    }

// Conversion

    private static Tuple4<Double, Long, Double, Double> toTuple(DoubleSummaryStatistics value) {
        return new Tuple4<>(value.getSum(), value.getCount(), value.getMin(), value.getMax());
    }

    private static DoubleSummaryStatistics toValue(Tuple4<Double, Long, Double, Double> tuple) {
        return new DoubleSummaryStatistics(tuple.getValue2(), tuple.getValue3(), tuple.getValue4(), tuple.getValue1());
    }
}
