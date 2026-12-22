
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.util;

import com.google.common.base.Converter;

import java.util.Map;
import java.util.Objects;

/**
 * Converted {@link Map.Entry}.
 *
 * @param <K> key type of this entry
 * @param <V> value type of this entry
 * @param <WK> key type of wrapped entry
 * @param <WV> value type of wrapped entry
 */
@SuppressWarnings("serial")
class ConvertedMapEntry<K, V, WK, WV> implements Map.Entry<K, V> {

    private final Converter<K, WK> keyConverter;
    private final Converter<V, WV> valueConverter;
    private final Map.Entry<WK, WV> wentry;

    ConvertedMapEntry(Converter<K, WK> keyConverter, Converter<V, WV> valueConverter, Map.Entry<WK, WV> wentry) {
        this.keyConverter = keyConverter;
        this.valueConverter = valueConverter;
        this.wentry = wentry;
    }

    public Converter<K, WK> getKeyConverter() {
        return this.keyConverter;
    }

    public Converter<V, WV> getValueConverter() {
        return this.valueConverter;
    }

// Map.Entry

    @Override
    public K getKey() {
        final WK key = this.wentry.getKey();
        return key != null ? this.keyConverter.reverse().convert(key) : null;
    }

    @Override
    public V getValue() {
        final WV value = this.wentry.getValue();
        return value != null ? this.valueConverter.reverse().convert(value) : null;
    }

    @Override
    public V setValue(V value) {
        final WV prev = this.wentry.setValue(value != null ? this.valueConverter.convert(value) : null);
        return prev != null ? this.valueConverter.reverse().convert(prev) : null;
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(this.getKey()) ^ Objects.hashCode(this.getValue());
    }

    @Override
    public boolean equals(Object obj) {
        if (obj == this)
            return true;
        if (obj == null || !(obj instanceof Map.Entry<?, ?> that))
            return false;
        return Objects.equals(that.getKey(), this.getKey())
          && Objects.equals(that.getValue(), this.getValue());
    }
}
