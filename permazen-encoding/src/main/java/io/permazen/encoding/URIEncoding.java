
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Converter;

import java.net.URI;
import java.net.URISyntaxException;

/**
 * {@link URI} type.
 *
 * <p>
 * Null values are supported by this class.
 *
 * <p>
 * <b>Note:</b> sort order is not consistent with {@link URI#compareTo URI.compareTo()}.
 */
public class URIEncoding extends StringConvertedEncoding<URI> {

    private static final long serialVersionUID = -7746505152033541526L;
    private static final Converter<URI, String> CONVERTER = ConvertedEncoding.converterFrom(URI::toString, URIEncoding::toValue);

// Constructor

    public URIEncoding(EncodingId encodingId) {
        super(encodingId, URI.class, URIEncoding.CONVERTER);
    }

// Conversion

    private static URI toValue(String string) {
        try {
            return new URI(string);
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException(String.format("invalid URI \"%s\"", string), e);
        }
    }
}
