#include <stdint.h>
/* Abstract one-key logical admission, no database or physical side effect. */
int admit(int existing, int exact, int64_t boot, int64_t requested_boot,
          int64_t generation, int64_t expected, int replicas, int commit_ok) {
    if (existing) return exact ? 2 : 3;
    if (boot <= 0 || requested_boot != boot || generation <= 0 ||
        generation == INT64_MAX || expected != generation ||
        replicas < 1 || replicas > 100000) return 0;
    return commit_ok ? 1 : 0;
}
