
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Converter;
import com.google.common.base.Preconditions;

import io.permazen.tuple.Tuple2;

import java.time.DateTimeException;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;

/**
 * Non-null {@link ZonedDateTime} type.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 *
 * <p>
 * Binary encoding is via the concatenation of the encodings of {@link OffsetDateTimeEncoding} and {@link ZoneIdEncoding}.
 */
public class ZonedDateTimeEncoding extends Concat2Encoding<ZonedDateTime, OffsetDateTime, ZoneId> {

    private static final long serialVersionUID = 2484375470437659420L;
    private static final Converter<ZonedDateTime, Tuple2<OffsetDateTime, ZoneId>> CONVERTER
      = ConvertedEncoding.converterFrom(ZonedDateTimeEncoding::toTuple, ZonedDateTimeEncoding::toValue);

// Constructor

    public ZonedDateTimeEncoding() {
        super(ZonedDateTime.class, new OffsetDateTimeEncoding(), new ZoneIdEncoding(null), ZonedDateTimeEncoding.CONVERTER);
    }

// Conversion

    private static Tuple2<OffsetDateTime, ZoneId> toTuple(ZonedDateTime value) {
        return new Tuple2<>(value.toOffsetDateTime(), value.getZone());
    }

    private static ZonedDateTime toValue(Tuple2<OffsetDateTime, ZoneId> tuple) {
        try {
            return ZonedDateTime.ofInstant(tuple.getValue1().toInstant(), tuple.getValue2());
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("invalid encoded ZonedDateTime", e);
        }
    }

// Encoding

    @Override
    public ZonedDateTime fromString(String string) {
        Preconditions.checkArgument(string != null, "null string");
        final OffsetDateTime offsetDateTime;
        final ZoneId zoneId;
        final int bracket = string.indexOf('[');
        if (bracket != -1 && string.charAt(string.length() - 1) == ']') {
            offsetDateTime = this.getTuple2Encoding().getEncoding1().fromString(string.substring(0, bracket));
            zoneId = this.getTuple2Encoding().getEncoding2().fromString(string.substring(bracket + 1, string.length() - 1));
        } else {
            offsetDateTime = this.getTuple2Encoding().getEncoding1().fromString(string);
            zoneId = offsetDateTime.getOffset();
        }
        try {
            return ZonedDateTime.ofInstant(offsetDateTime.toInstant(), zoneId);
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("invalid encoded ZonedDateTime", e);
        }
    }

    @Override
    public String toString(ZonedDateTime zonedDateTime) {
        Preconditions.checkArgument(zonedDateTime != null, "null zonedDateTime");
        return zonedDateTime.toString();
    }

    @Override
    public boolean sortsNaturally() {
        return false;
    }
}
