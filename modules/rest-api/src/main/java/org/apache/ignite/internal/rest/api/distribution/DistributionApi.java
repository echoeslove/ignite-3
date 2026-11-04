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

package org.apache.ignite.internal.rest.api.distribution;

import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Post;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import java.util.concurrent.CompletableFuture;

/** On-demand primary balancing; there is no persistent operation or background observer. */
@Controller("/management/v1/distribution")
@Tag(name = "distribution")
public interface DistributionApi {
    /**
     * Stops renewals for selected leases using a single conditional update on the active PD.
     *
     * @return Number of submitted redirections; actual transfers follow the native lease protocol.
     */
    @Post("/balance-leases")
    @Operation(summary = "Submit primary balancing on the active placement driver",
            description = "Returns submitted moves, not completed transfers. Non-active PD or CAS conflict returns 409. "
                    + "A timeout has an unknown commit outcome. Primary changes may fail in-flight transactions.")
    CompletableFuture<Integer> balanceLeases();
}
