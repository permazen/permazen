
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Converter;
import com.google.common.base.Preconditions;

import io.permazen.tuple.Tuple2;

import java.time.DateTimeException;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;

/**
 * Non-null {@link OffsetTime} type.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 *
 * <p>
 * Binary encoding is via the concatenation of the encodings of {@link LongEncoding} and {@link ZoneOffset}, where the first value
 * is the {@linkplain LocalTime#toNanoOfDay nanoseconds in the day} normalized to {@link ZoneOffset#UTC UTC}.
 * This keeps the binary sort order consistent with {@link OffsetTime#compareTo}.
 */
public class OffsetTimeEncoding extends Concat2Encoding<OffsetTime, Long, ZoneOffset> {

    private static final long NANOS_PER_SECOND = 1_000_000_000L;

    private static final long serialVersionUID = -42507926581583354L;
    private static final Converter<OffsetTime, Tuple2<Long, ZoneOffset>> CONVERTER
      = ConvertedEncoding.converterFrom(OffsetTimeEncoding::toTuple, OffsetTimeEncoding::toValue);

// Constructor

    public OffsetTimeEncoding() {
        super(OffsetTime.class, new LongEncoding(null), new ZoneOffsetEncoding(), OffsetTimeEncoding.CONVERTER);
    }

// Conversion

    private static Tuple2<Long, ZoneOffset> toTuple(OffsetTime value) {
        return new Tuple2<>(
          value.toLocalTime().toNanoOfDay() - value.getOffset().getTotalSeconds() * NANOS_PER_SECOND,
          value.getOffset());
    }

    private static OffsetTime toValue(Tuple2<Long, ZoneOffset> tuple) {
        final LocalTime localTime;
        try {
            localTime = LocalTime.ofNanoOfDay(tuple.getValue1() + tuple.getValue2().getTotalSeconds() * NANOS_PER_SECOND);
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("invalid encoded OffsetTime", e);
        }
        return OffsetTime.of(localTime, tuple.getValue2());
    }

// Encoding

    @Override
    public OffsetTime fromString(String string) {
        Preconditions.checkArgument(string != null, "null string");
        try {
            return OffsetTime.parse(string);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("invalid OffsetTime", e);
        }
    }

    @Override
    public String toString(OffsetTime offsetTime) {
        Preconditions.checkArgument(offsetTime != null, "null offsetTime");
        return offsetTime.toString();
    }

    @Override
    public boolean sortsNaturally() {
        return true;
    }
}
