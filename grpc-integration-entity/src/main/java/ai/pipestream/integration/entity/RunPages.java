package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.ListRunsRequest;
import ai.pipestream.integration.v1.ListRunsResponse;
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.RunKind;
import ai.pipestream.integration.v1.RunState;
import java.util.List;

/** Filters and pages the runs for {@code ListRuns}. */
final class RunPages {

    /** Page size of a request that names none. */
    static final int DEFAULT_PAGE_SIZE = 50;

    private RunPages() {
    }

    /**
     * One page of the runs that pass a request's filters.
     *
     * @param newestFirst every run, newest first
     * @param request the filters, the page size and the token of the run the page follows
     * @return the page and, when runs remain, the token of its last run
     */
    static ListRunsResponse page(List<Run> newestFirst, ListRunsRequest request) {
        if (request.getPageSize() < 0) {
            throw EntityErrors.invalid("page_size must not be negative");
        }
        List<Run> matching = newestFirst.stream()
                .filter(run -> request.getConnectionId().isEmpty()
                        || run.getConnectionId().equals(request.getConnectionId()))
                .filter(run -> request.getKind() == RunKind.RUN_KIND_UNSPECIFIED || run.getKind() == request.getKind())
                .filter(run -> request.getState() == RunState.RUN_STATE_UNSPECIFIED
                        || run.getState() == request.getState())
                .toList();
        int from = 0;
        if (!request.getPageToken().isEmpty()) {
            from = -1;
            for (int i = 0; i < matching.size(); i++) {
                if (matching.get(i).getRunId().equals(request.getPageToken())) {
                    from = i + 1;
                    break;
                }
            }
            if (from < 0) {
                throw EntityErrors.invalid("page_token names no listed run");
            }
        }
        int size = request.getPageSize() == 0 ? DEFAULT_PAGE_SIZE : request.getPageSize();
        int to = from + Math.min(matching.size() - from, size);
        ListRunsResponse.Builder page = ListRunsResponse.newBuilder().addAllRuns(matching.subList(from, to));
        if (to < matching.size()) {
            page.setNextPageToken(matching.get(to - 1).getRunId());
        }
        return page.build();
    }
}
