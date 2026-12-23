
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.util;

import com.google.common.reflect.TypeToken;

import io.permazen.test.TestSupport;

import java.util.List;

import org.testng.Assert;
import org.testng.annotations.Test;

public class TypeTokensTest extends TestSupport {

    @Test
    public void testQuestionMark() {
        @SuppressWarnings("rawtypes")
        final TypeToken<? extends List> type1 = TypeTokens.getWildcardedType(List.class);
        @SuppressWarnings("rawtypes")
        final TypeToken<? extends List> type2 = new TypeToken<List<?>>() { };
        Assert.assertEquals(type1, type2);
        Assert.assertEquals(type2, type1);
    }
}
