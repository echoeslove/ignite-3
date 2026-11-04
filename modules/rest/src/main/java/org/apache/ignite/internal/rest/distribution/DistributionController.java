/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ignite.internal.rest.distribution;

import static io.micronaut.http.HttpStatus.CONFLICT;
import static io.micronaut.http.HttpStatus.GATEWAY_TIMEOUT;
import static org.apache.ignite.internal.util.ExceptionUtils.unwrapCause;

import io.micronaut.http.annotation.Controller;
import io.micronaut.http.exceptions.HttpStatusException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.ignite.internal.placementdriver.PlacementDriverManager;
import org.apache.ignite.internal.rest.ResourceHolder;
import org.apache.ignite.internal.rest.api.distribution.DistributionApi;

/** A thin manual trigger; it does not track migration progress. */
@Controller("/management/v1/distribution")
public class DistributionController implements DistributionApi, ResourceHolder {
    private PlacementDriverManager manager;

    public DistributionController(PlacementDriverManager manager) {
        this.manager = manager;
    }

    @Override
    public CompletableFuture<Integer> balanceLeases() {
        return manager.balanceLeases().orTimeout(10, TimeUnit.SECONDS).handle((moves, error) -> {
            if (error == null) {
                return moves;
            }
            Throwable cause = unwrapCause(error);
            if (cause instanceof IllegalStateException) {
                throw new HttpStatusException(CONFLICT, cause.getMessage());
            }
            if (cause instanceof TimeoutException) {
                throw new HttpStatusException(GATEWAY_TIMEOUT, "Balance submission timed out; commit outcome is unknown");
            }
            throw new CompletionException(cause);
        });
    }

    @Override
    public void cleanResources() {
        manager = null;
    }
}
