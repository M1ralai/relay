// go compiles only the C files next to the package, so all of src is here except
// main.c. they are normally separate, that is why the static names that more
// than one of them has get a prefix.

#ifndef _DEFAULT_SOURCE
#define _DEFAULT_SOURCE
#endif

#include "src/config.c"
#include "src/platform.c"
#include "src/event.c"
#include "src/subscribers.c"

#define lock log_lock
#include "src/log.c"
#undef lock

#define lock topic_lock
#include "src/topic.c"
#undef lock

#define lock mailbox_lock
#include "src/mailbox.c"
#undef lock

#define lock storage_lock
#define config storage_config
#define now_ms storage_now_ms
#include "src/storage.c"
#undef lock
#undef config
#undef now_ms

#include "src/client.c"

#define config server_config
#include "src/network.c"
#undef config
