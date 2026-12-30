
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Converter;

import java.io.File;

/**
 * {@link File} type.
 *
 * <p>
 * Null values are supported by this class.
 */
public class FileEncoding extends StringConvertedEncoding<File> {

    private static final long serialVersionUID = -8784371602920299513L;
    private static final Converter<File, String> CONVERTER = ConvertedEncoding.converterFrom(File::toString, File::new);

    public FileEncoding(EncodingId encodingId) {
        super(encodingId, File.class, FileEncoding.CONVERTER);
    }
}
