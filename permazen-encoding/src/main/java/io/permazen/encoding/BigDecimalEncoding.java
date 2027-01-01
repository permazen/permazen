
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Preconditions;

import io.permazen.util.LongEncoder;
import io.permazen.util.UnsignedIntEncoder;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.OptionalInt;

/**
 * Non-null {@link BigDecimal} type.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 *
 * <p>
 * This class' encoding preserves precision information, and therefore treats as distinct instances that differ only in
 * trailing zeroes after the decimal point. For example, {@code 1.23 < 1.230}.
 *
 * <p>
 * As a result, this class' {@link #compare compare()} method is consistent with {@link BigDecimal#equals BigDecimal.equals()},
 * unlike {@link BigDecimal}'s own {@link BigDecimal#compareTo compareTo()} method, which is not. However, it's not the
 * case that this encoding {@link #sortsNaturally sortsNaturally()} because {@link BigDecimal}'s natural ordering compares
 * instances as the same if they differ only in number of trailing zeroes after the decimal point.
 */
public class BigDecimalEncoding extends AbstractEncoding<BigDecimal> {

    private static final long serialVersionUID = -6401896548616656154L;

    private static final int FLAG_NEGATIVE = 0x01;
    private static final int FLAG_ZERO = 0x02;
    private static final int FLAG_POSITIVE = 0x03;

    private final boolean obsoleteFormat;

    /**
     * Default constructor.
     *
     * <p>
     * Equivalent to: {@code BigDecimalEncoding(false)}.
     */
    public BigDecimalEncoding() {
        this(false);
    }

    /**
     * Constructor.
     *
     * @param obsoleteFormat use the older, obsolete encoding that doesn't support zeroes with negative scale
     * @deprecated The obsolete format does not support {@link BigDecimal#ZERO} with negative scale.
     */
    @Deprecated(forRemoval = true, since = "5.3.0")
    public BigDecimalEncoding(boolean obsoleteFormat) {
        super(BigDecimal.class);
        this.obsoleteFormat = obsoleteFormat;
    }

// Encoding

    @Override
    public boolean supportsNull() {
        return false;
    }

    @Override
    public boolean sortsNullLast() {
        return false;
    }

    @Override
    public boolean hasPrefix0x00() {
        return false;
    }

    @Override
    public boolean hasPrefix0xff() {
        return false;
    }

    @Override
    public BigDecimal read(InputStream input) throws IOException {

        // Read sign byte
        Preconditions.checkArgument(input != null);
        final boolean negative;
        switch (input.read()) {
        case FLAG_ZERO:
            final int scale = this.obsoleteFormat ? UnsignedIntEncoder.read(input) : LongEncoder.readInt(input);
            return new BigDecimal(BigInteger.ZERO, scale);
        case FLAG_NEGATIVE:
            negative = true;
            break;
        case FLAG_POSITIVE:
            negative = false;
            break;
        case -1:
            throw new EOFException();
        default:
            throw new IllegalArgumentException("invalid encoded BigDecimal");
        }

        // Read exponent
        long exponent = LongEncoder.read(input);
        Preconditions.checkArgument(exponent != Long.MIN_VALUE, "invalid encoded BigDecimal");
        if (negative)
            exponent = -exponent;

        // Read BigInteger digits
        final StringBuilder digits = new StringBuilder();
        final int flip = negative ? 0xff : 0x00;
      digitsLoop:
        while (true) {
            int value = input.read();
            if (value == -1)
                throw new EOFException();
            assert (value & ~0xff) == 0;
            value ^= flip;
            for (int nibble : new int[] { value >> 4, value & 0x0f }) {
                if (nibble-- == 0)
                    break digitsLoop;
                if (nibble > 9)
                    throw new IllegalArgumentException("invalid encoded BigDecimal");
                digits.append(Character.forDigit(nibble, 10));
            }
        }
        final BigInteger unscaledValue = new BigInteger(digits.toString());
        final long scale = (long)digits.length() - 1L - exponent;
        Preconditions.checkArgument((int)scale == scale, "invalid encoded BigDecimal");
        BigDecimal value = new BigDecimal(unscaledValue, (int)scale);
        return negative ? value.negate() : value;
    }

    @Override
    public void write(OutputStream output, BigDecimal value) throws IOException {

        // Sanity check
        Preconditions.checkArgument(output != null);
        Preconditions.checkArgument(value != null);

        // Handle zero
        if (value.signum() == 0) {
            output.write(FLAG_ZERO);
            final int scale = value.scale();
            if (this.obsoleteFormat)
                UnsignedIntEncoder.write(output, scale);
            else
                LongEncoder.write(output, scale);
            return;
        }

        // Get parts
        final boolean negative = value.signum() < 0;
        if (negative)
            value = value.abs();
        final String digits;
        final long exponent;
        if (value.unscaledValue().equals(BigInteger.ZERO)) {
            final char[] array = new char[value.scale() + 1];
            Arrays.fill(array, '0');
            digits = new String(array);
        } else
            digits = value.unscaledValue().toString();
        exponent = (long)digits.length() - 1L - (long)value.scale();

        // Write sign byte
        output.write(negative ? FLAG_NEGATIVE : FLAG_POSITIVE);

        // Write exponent
        LongEncoder.write(output, negative ? -exponent : exponent);

        // Write digits
        final int flip = negative ? 0xff : 0x00;
        int nextByte = 0;
        for (int i = 0; i < digits.length(); i++) {
            final int digit = Character.digit(digits.charAt(i), 10);
            assert digit >= 0 && digit < 10;
            nextByte = (nextByte << 4) | (digit + 1);
            if ((i & 1) == 1)
                output.write(nextByte ^ flip);
        }
        if ((digits.length() & 1) == 1)
            nextByte <<= 4;
        else
            nextByte = 0;
        output.write(nextByte ^ flip);
    }

    @Override
    public void skip(InputStream input) throws IOException {
        Preconditions.checkArgument(input != null);
        final int signByte = input.read();
        final int flip;
        switch (signByte) {
        case FLAG_ZERO:
            if (this.obsoleteFormat)
                UnsignedIntEncoder.skip(input);
            else
                LongEncoder.skip(input);
            return;
        case FLAG_POSITIVE:
            flip = 0x00;
            break;
        case FLAG_NEGATIVE:
            flip = 0xff;
            break;
        case -1:
            throw new EOFException();
        default:
            throw new IllegalArgumentException("invalid encoded BigDecimal");
        }
        LongEncoder.skip(input);
        while (true) {
            final int value = input.read();
            if (value == -1)
                throw new EOFException();
            if (((value ^ flip) & 0x0f) == 0)
                break;
        }
    }

    @Override
    public String toString(BigDecimal value) {
        Preconditions.checkArgument(value != null, "null value");
        return value.toString();
    }

    @Override
    public BigDecimal fromString(String string) {
        Preconditions.checkArgument(string != null, "null string");
        return new BigDecimal(string);
    }

    @Override
    public int compare(BigDecimal value1, BigDecimal value2) {
        int diff = value1.compareTo(value2);
        if (diff != 0)
            return diff;
        return value1.signum() < 0 ?
          Integer.compare(value2.scale(), value1.scale()) : Integer.compare(value1.scale(), value2.scale());
    }

    @Override
    public OptionalInt getFixedWidth() {
        return OptionalInt.empty();
    }

    @Override
    public boolean sortsNaturally() {
        return false;
    }
}
