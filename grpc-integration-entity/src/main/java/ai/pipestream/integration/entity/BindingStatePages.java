package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.ListSinkBindingStatesRequest;
import ai.pipestream.integration.v1.ListSinkBindingStatesResponse;
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.SinkBindingState;
import java.util.List;
import java.util.NavigableSet;
import java.util.TreeSet;
import java.util.function.Function;

/** Selects and pages the sink bindings for {@code ListSinkBindingStates}. */
final class BindingStatePages {

    private BindingStatePages() {
    }

    /**
     * One page of the states of the bindings a request asks for, in binding_id order.
     *
     * @param bindings every binding of the catalog
     * @param states gives the state of a binding by its id
     * @param request the bindings, the page size and the id of the binding the page follows
     * @return the page and, when bindings remain, the token of its last one
     * @throws io.grpc.StatusRuntimeException NOT_FOUND when a binding asked for is not in the catalog,
     *     INVALID_ARGUMENT when the page size is negative
     */
    static ListSinkBindingStatesResponse page(List<SinkBinding> bindings, Function<String, SinkBindingState> states,
            ListSinkBindingStatesRequest request) {
        if (request.getPageSize() < 0) {
            throw EntityErrors.invalid("page_size must not be negative");
        }
        NavigableSet<String> bound = new TreeSet<>();
        bindings.forEach(binding -> bound.add(binding.getBindingId()));
        NavigableSet<String> asked = request.getBindingIdsCount() == 0 ? bound
                : new TreeSet<>(request.getBindingIdsList());
        for (String bindingId : asked) {
            if (!bound.contains(bindingId)) {
                throw EntityErrors.notFound("binding " + bindingId);
            }
        }
        NavigableSet<String> rest = asked.tailSet(request.getPageToken(), false);
        List<String> listed = rest.stream()
                .limit(request.getPageSize() == 0 ? RunPages.DEFAULT_PAGE_SIZE : request.getPageSize()).toList();
        ListSinkBindingStatesResponse.Builder page = ListSinkBindingStatesResponse.newBuilder();
        listed.forEach(bindingId -> page.addStates(states.apply(bindingId)));
        if (listed.size() < rest.size()) {
            page.setNextPageToken(listed.getLast());
        }
        return page.build();
    }
}
