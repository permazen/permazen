
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Converter;

import java.util.regex.Pattern;

/**
 * Obsolete encoding for {@link Pattern} objects.
 *
 * <p>
 * Null values are supported by this class.
 *
 * <p>
 * <b>Note:</b> equality is defined by this encoder as having exactly equal pattern strings.
 * This is not consistent with the method {@link Pattern#equals Pattern.equals()}, which is not implemented
 * and therefore defaults to object identity.
 *
 * @deprecated This encoding does not preserve {@link Pattern#flags flags()} associated with the {@link Pattern}.
 *  Use {@link PatternEncoding} instead.
 */
@Deprecated(forRemoval = true, since = "5.3.0")
public class OldPatternEncoding extends StringConvertedEncoding<Pattern> {

    private static final long serialVersionUID = -6406385779194286899L;
    private static final Converter<Pattern, String> CONVERTER
      = ConvertedEncoding.converterFrom(Pattern::toString, Pattern::compile);

    public OldPatternEncoding(EncodingId encodingId) {
        super(encodingId, Pattern.class, OldPatternEncoding.CONVERTER);
    }
}
