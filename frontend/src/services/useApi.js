import { useEffect, useState } from 'react';

const loadingState = {
  data: null,
  loading: true,
  error: null,
};

export default function useApi(loader, deps) {
  const [request, setRequest] = useState({
    deps,
    state: loadingState,
  });

  const changed =
    deps.length !== request.deps.length ||
    deps.some((dep, i) => !Object.is(dep, request.deps[i]));

  if (changed) {
    setRequest({ deps, state: loadingState });
  }

  useEffect(() => {
    const controller = new AbortController();

    loader(controller.signal)
      .then((data) => {
        if (!controller.signal.aborted) {
          setRequest({
            deps,
            state: { data, loading: false, error: null },
          });
        }
      })
      .catch((error) => {
        if (!controller.signal.aborted &&
            error.name !== 'AbortError') {
          setRequest({
            deps,
            state: { data: null, loading: false, error },
          });
        }
      });

    return () => controller.abort();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, deps);

  return changed ? loadingState : request.state;
}
