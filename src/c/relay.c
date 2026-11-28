//
//  Use this file to import your target's public headers that you would like to expose to Swift.
//

#import "absd.h"
#import <mach/mach.h>
#import <sys/sysctl.h>
#import <stdio.h>
#import <stdlib.h>
#import <CoreFoundation/CoreFoundation.h>

extern kern_return_t bootstrap_look_up(mach_port_t bp, const char *service_name, mach_port_t *sp);

mach_port_t ABSD_PORT = MACH_PORT_NULL;

uint32_t NAC_MAGIC = 0x50936603;

// stdout is a file under launchd (fully buffered), so flush each line.
#define LOG(...) do { printf(__VA_ARGS__); fflush(stdout); } while (0)

// Forget the absd port so the next call looks it up again (absd may have restarted, which
// leaves the cached send right dead and every later call failing).
static void absd_port_reset(void) {
    if (ABSD_PORT != MACH_PORT_NULL) {
        mach_port_deallocate(mach_task_self(), ABSD_PORT);
        ABSD_PORT = MACH_PORT_NULL;
    }
}

int nac_init(const void *certificate_bytes, size_t certificate_len, uint64_t *out_ctx, void **out_session_request, size_t *session_requestCnt) {
    if (ABSD_PORT == MACH_PORT_NULL) {
        kern_return_t kret = bootstrap_look_up(bootstrap_port, "com.apple.absd", &ABSD_PORT);
        if (kret != KERN_SUCCESS) {
            LOG("bootstrap_look_up failed: %d\n", kret);
            ABSD_PORT = MACH_PORT_NULL;
            return kret;
        }
    }

    // endianness? what's that?
    int ret = rawNACInit(ABSD_PORT, NAC_MAGIC, (vm_offset_t)certificate_bytes, certificate_len, out_ctx, (vm_offset_t *)out_session_request, (mach_msg_type_number_t *)session_requestCnt);
    if (ret != 0) {
        LOG("remoteNACInit failed: %d\n", ret);
        absd_port_reset();
        return ret;
    }

    return 0;
}

int nac_key_establishment(uint64_t val_ctx, const void *session_response, size_t session_response_len) {
    if (ABSD_PORT == MACH_PORT_NULL) {
        return MACH_SEND_INVALID_DEST;
    }
    int ret = rawNACKeyEstablishment(ABSD_PORT, NAC_MAGIC, val_ctx, (vm_offset_t)session_response, session_response_len);
    if (ret != 0) {
        LOG("remoteNACKeyEstablishment failed: %d\n", ret);
        absd_port_reset();
    }
    return ret;
}

int nac_sign(uint64_t val_ctx, const void* data, size_t data_len, void **out_signature, size_t* out_sig_len) {
    if (ABSD_PORT == MACH_PORT_NULL) {
        return MACH_SEND_INVALID_DEST;
    }
    int ret = rawNACSign(ABSD_PORT, NAC_MAGIC, val_ctx, (vm_offset_t)data, data_len, (vm_offset_t *)out_signature, (mach_msg_type_number_t *)out_sig_len);
    if (ret != 0) {
        LOG("remoteNACSign failed: %d\n", ret);
        absd_port_reset();
        return ret;
    }
    return 0;
}

extern CFTypeRef MGCopyAnswer(CFStringRef property);

// Returns a malloc'd UTF-8 copy of a MobileGestalt string answer, or NULL when the key has no
// answer or the answer isn't a string (the caller frees it with free()).
char* mg_copy_answer(const char* firstProperty) {
    CFStringRef property = CFStringCreateWithCString(kCFAllocatorDefault, firstProperty, kCFStringEncodingUTF8);
    if (property == NULL) {
        return NULL;
    }
    CFTypeRef answer = MGCopyAnswer(property);
    CFRelease(property);
    if (answer == NULL) {
        return NULL;
    }
    if (CFGetTypeID(answer) != CFStringGetTypeID()) {
        CFRelease(answer);
        return NULL;
    }

    CFIndex max_size = CFStringGetMaximumSizeForEncoding(CFStringGetLength((CFStringRef)answer), kCFStringEncodingUTF8) + 1;
    char *buf = calloc(1, (size_t)max_size);
    if (buf == NULL) {
        CFRelease(answer);
        return NULL;
    }
    if (!CFStringGetCString((CFStringRef)answer, buf, max_size, kCFStringEncodingUTF8)) {
        free(buf);
        CFRelease(answer);
        return NULL;
    }
    CFRelease(answer);
    return buf;
}

// IOKit power management (IOPMLib.h isn't in the iOS SDK headers, but the functions are there).
typedef uint32_t IOPMAssertionID;
typedef uint32_t IOPMAssertionLevel;
#define kIOPMAssertionLevelOn 255
extern int IOPMAssertionCreateWithName(CFStringRef assertion_type, IOPMAssertionLevel level, CFStringRef name, IOPMAssertionID *assertion_id);
extern int IOPMAssertionRelease(IOPMAssertionID assertion_id);

// Takes a power assertion of the given type (e.g. "PreventUserIdleSystemSleep") and keeps it
// until power_release() or exit. Returns the IOReturn (0 = success).
int power_assert(const char *assertion_type, const char *name, uint32_t *out_id) {
    CFStringRef type = CFStringCreateWithCString(kCFAllocatorDefault, assertion_type, kCFStringEncodingUTF8);
    CFStringRef reason = CFStringCreateWithCString(kCFAllocatorDefault, name, kCFStringEncodingUTF8);
    int ret = -1;
    if (type != NULL && reason != NULL) {
        IOPMAssertionID assertion_id = 0;
        ret = IOPMAssertionCreateWithName(type, kIOPMAssertionLevelOn, reason, &assertion_id);
        if (ret == 0 && out_id != NULL) {
            *out_id = assertion_id;
        }
    }
    if (type != NULL) CFRelease(type);
    if (reason != NULL) CFRelease(reason);
    return ret;
}

int power_release(uint32_t assertion_id) {
    return IOPMAssertionRelease(assertion_id);
}
