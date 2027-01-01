
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Preconditions;
import com.google.common.reflect.TypeToken;

import io.permazen.tuple.Tuple;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.OptionalInt;
import java.util.stream.Stream;

/**
 * Support superclass for non-null {@link Encoding}s of {@link Tuple} classes created by concatenating
 * the component {@link Encoding}s.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 */
public abstract class TupleEncoding<T extends Tuple> extends AbstractEncoding<T> {

    private static final long serialVersionUID = 8691368371643936848L;

    final ArrayList<Encoding<?>> encodings;
    final int size;

// Constructors

    /**
     * Constructor.
     *
     * @param typeToken this encoding's composite value type
     * @param encodings encodings to concatenate
     * @throws IllegalArgumentException if {@code typeToken} or {@code encodings} or any individual encoding is null
     * @throws IllegalArgumentException if {@code encodings} is empty
     */
    protected TupleEncoding(TypeToken<T> typeToken, Encoding<?>... encodings) {
        super(typeToken);
        Preconditions.checkArgument(encodings != null, "null encodings");
        Preconditions.checkArgument(encodings.length > 0, "zero encodings");
        Stream.of(encodings).forEach(encoding -> Preconditions.checkArgument(encoding != null, "null encoding"));
        this.encodings = new ArrayList<>(Arrays.<Encoding<?>>asList(encodings));
        this.size = this.encodings.size();
    }

// Public Methods

    /**
     * Get the number of component encodings in this encoding.
     *
     * @return number of component encodings
     */
    public int getSize() {
        return this.size;
    }

// Encoding

    @Override
    public T read(InputStream input) throws IOException {
        final Object[] values = new Object[this.size];
        for (int i = 0; i < this.size; i++)
            values[i] = this.encodings.get(i).read(input);
        return this.createTuple(values);
    }

    @Override
    public void write(OutputStream output, T tuple) throws IOException {
        final List<Object> values = this.asList(tuple);
        for (int i = 0; i < this.size; i++)
            this.validateAndWrite(this.encodings.get(i), output, values.get(i));
    }

    // This method exists solely to bind the generic type parameters
    private <E> void validateAndWrite(Encoding<E> encoding, OutputStream output, Object value) throws IOException {
        encoding.write(output, encoding.validate(value));
    }

    @Override
    public void skip(InputStream input) throws IOException {
        for (Encoding<?> encoding : this.encodings)
            encoding.skip(input);
    }

    @Override
    public String toString(T tuple) {
        Preconditions.checkArgument(tuple != null, "null tuple");
        final List<Object> values = this.asList(tuple);
        final String[] elements = new String[this.size];
        for (int i = 0; i < this.size; i++)
            elements[i] = this.toString(this.encodings.get(i), values.get(i));
        return ArrayEncoding.toArrayString(elements, true);
    }

    @Override
    public T fromString(String string) {
        Preconditions.checkArgument(string != null, "null string");
        final String[] elements = ArrayEncoding.fromArrayString(string);
        if (elements.length != this.size) {
            throw new IllegalArgumentException(String.format(
              "wrong number of elements (%d) in %d-tuple", elements.length, this.size));
        }
        final Object[] values = new Object[this.size];
        for (int i = 0; i < this.size; i++)
            values[i] = this.encodings.get(i).fromString(elements[i]);
        return this.createTuple(values);
    }

    @Override
    public int compare(Tuple tuple1, Tuple tuple2) {
        final List<Object> values1 = this.asList(tuple1);
        final List<Object> values2 = this.asList(tuple2);
        for (int i = 0; i < this.size; i++) {
            final int diff = this.compare(this.encodings.get(i), values1.get(i), values2.get(i));
            if (diff != 0)
                return diff;
        }
        return 0;
    }

    @SuppressWarnings("unchecked")
    public T validate(Object obj) {
        final T tuple = super.validate(obj);
        final List<Object> values = tuple.asList();
        Preconditions.checkArgument(values.size() == this.size, "wrong tuple size");
        for (int i = 0; i < this.size; i++)
            this.encodings.get(i).validate(values.get(i));
        return tuple;
    }

    @Override
    public boolean supportsNull() {
        return false;
    }

    @Override
    public boolean sortsNullLast() {
        return false;
    }

    // Tuple classes do not implement Comparable
    @Override
    public boolean sortsNaturally() {
        return false;
    }

    @Override
    public boolean hasPrefix0xff() {
        return this.encodings.get(0).hasPrefix0xff();
    }

    @Override
    public boolean hasPrefix0x00() {
        return this.encodings.get(0).hasPrefix0x00();
    }

    @Override
    public OptionalInt getFixedWidth() {
        int total = 0;
        for (Encoding<?> encoding : this.encodings) {
            final OptionalInt width = encoding.getFixedWidth();
            if (width.isEmpty())
                return width;
            total += width.getAsInt();
        }
        return OptionalInt.of(total);
    }

// Internal methods

    protected abstract T createTuple(Object[] values);

    private List<Object> asList(Tuple tuple) {
        Preconditions.checkArgument(tuple != null, "null tuple");
        final List<Object> list = tuple.asList();
        if (list.size() != this.size)
            throw new IllegalArgumentException(String.format("tuple has the wrong cardinality %d != %d", list.size(), this.size));
        return list;
    }

    // This method exists solely to bind the generic type parameters
    private <T> String toString(Encoding<T> encoding, Object obj) {
        return encoding.toString(encoding.validate(obj));
    }

    // This method exists solely to bind the generic type parameters
    private <T> int compare(Encoding<T> encoding, Object obj1, Object obj2) {
        return encoding.compare(encoding.validate(obj1), encoding.validate(obj2));
    }
}
