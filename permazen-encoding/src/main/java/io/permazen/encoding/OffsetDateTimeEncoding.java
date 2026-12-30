
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Converter;
import com.google.common.base.Preconditions;

import io.permazen.tuple.Tuple2;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;

/**
 * Non-null {@link OffsetDateTime} type.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 *
 * <p>
 * Binary encoding is via the concatenation of the encodings of {@link Instant} and {@link ZoneOffset}.
 */
public class OffsetDateTimeEncoding extends Concat2Encoding<OffsetDateTime, Instant, ZoneOffset> {

    private static final long serialVersionUID = -1216769026293613698L;
    private static final Converter<OffsetDateTime, Tuple2<Instant, ZoneOffset>> CONVERTER
      = ConvertedEncoding.converterFrom(OffsetDateTimeEncoding::toTuple, OffsetDateTimeEncoding::toValue);

// Constructor

    public OffsetDateTimeEncoding() {
        super(OffsetDateTime.class, new InstantEncoding(), new ZoneOffsetEncoding(), OffsetDateTimeEncoding.CONVERTER);
    }

// Conversion

    private static Tuple2<Instant, ZoneOffset> toTuple(OffsetDateTime value) {
        return new Tuple2<>(value.toInstant(), value.getOffset());
    }

    private static OffsetDateTime toValue(Tuple2<Instant, ZoneOffset> tuple) {
        try {
            return OffsetDateTime.ofInstant(tuple.getValue1(), tuple.getValue2());
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("invalid encoded OffsetDateTime", e);
        }
    }

// Encoding

    @Override
    public OffsetDateTime fromString(String string) {
        Preconditions.checkArgument(string != null, "null string");
        try {
            return OffsetDateTime.parse(string);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("invalid OffsetDateTime", e);
        }
    }

    @Override
    public String toString(OffsetDateTime offsetDateTime) {
        Preconditions.checkArgument(offsetDateTime != null, "null offsetDateTime");
        return offsetDateTime.toString();
    }

    @Override
    public boolean sortsNaturally() {
        return true;
    }
}
