#pragma once
#include <string>
#include <openssl/hmac.h>
#include <openssl/evp.h>
#include <openssl/bio.h>
#include <openssl/buffer.h>
#include <chrono>
#include <ctime>
#include <cstdio>
#include <sstream>

namespace okx {

// Unix epoch в СЕКУНДАХ (OKX требует секунды для login)
    inline std::string now_sec_str() {
        auto now = std::chrono::system_clock::now();
        auto sec = std::chrono::duration_cast<std::chrono::seconds>(
                now.time_since_epoch()).count();
        return std::to_string(sec);
    }

// Base64 без переносов строк
    inline std::string base64_encode(const unsigned char* data, int len) {
        BIO* b64 = BIO_new(BIO_f_base64());
        BIO* mem = BIO_new(BIO_s_mem());
        b64 = BIO_push(b64, mem);
        BIO_set_flags(b64, BIO_FLAGS_BASE64_NO_NL);
        BIO_write(b64, data, len);
        BIO_flush(b64);
        BUF_MEM* ptr = nullptr;
        BIO_get_mem_ptr(b64, &ptr);
        std::string out(ptr->data, ptr->length);
        BIO_free_all(b64);
        return out;
    }

// Login signature: Base64(HMAC-SHA256(secret, timestamp + "GET" + "/users/self/verify"))
    inline std::string login_sign(const std::string& timestamp,
                                  const std::string& secret) {
        std::string prehash = timestamp + "GET" + "/users/self/verify";
        unsigned char digest[EVP_MAX_MD_SIZE];
        unsigned int digest_len = 0;
        HMAC(EVP_sha256(),
             secret.c_str(), static_cast<int>(secret.size()),
             reinterpret_cast<const unsigned char*>(prehash.c_str()),
             prehash.size(), digest, &digest_len);
        return base64_encode(digest, static_cast<int>(digest_len));
    }

// Login message для private WebSocket
    inline std::string make_login_msg(const std::string& api_key,
                                      const std::string& secret,
                                      const std::string& passphrase) {
        std::string ts   = now_sec_str();
        std::string sign = login_sign(ts, secret);
        std::ostringstream msg;
        msg << R"({"op":"login","args":[{"apiKey":")" << api_key
            << R"(","passphrase":")" << passphrase
            << R"(","timestamp":")" << ts
            << R"(","sign":")" << sign << R"("}]})";
        return msg.str();
    }

} // namespace okx