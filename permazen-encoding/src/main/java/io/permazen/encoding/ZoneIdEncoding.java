
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Converter;

import java.time.DateTimeException;
import java.time.ZoneId;

/**
 * {@link ZoneId} type.
 *
 * <p>
 * Null values are supported by this class.
 */
public class ZoneIdEncoding extends StringConvertedEncoding<ZoneId> {

    private static final long serialVersionUID = -4059733969700779261L;
    private static final Converter<ZoneId, String> CONVERTER
      = ConvertedEncoding.converterFrom(zoneId -> zoneId.normalized().getId(), ZoneIdEncoding::parse);

    public ZoneIdEncoding(EncodingId encodingId) {
        super(encodingId, ZoneId.class, ZoneIdEncoding.CONVERTER);
    }

    private static ZoneId parse(String id) {
        try {
            return ZoneId.of(id);
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("invalid encoded ZoneId", e);
        }
    }
}
