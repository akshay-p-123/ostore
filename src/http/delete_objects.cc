#include "http/delete_objects.h"

#include <expat.h>

#include <memory>
#include <new>
#include <string_view>
#include <utility>

namespace ostore::http {
namespace {

constexpr std::size_t kMaxEntries = 1000;  // the limit of S3

// Expat calls these functions while it reads. They follow where in the document it is.
class Reader {
public:
    Reader() : parser_(XML_ParserCreate("UTF-8"), XML_ParserFree) {
        if (!parser_) throw std::bad_alloc();
        XML_SetUserData(parser_.get(), this);
        XML_SetElementHandler(
            parser_.get(),
            [](void* self, const char* name, const char**) { get(self).start(name); },
            [](void* self, const char*) { get(self).end(); });
        XML_SetCharacterDataHandler(parser_.get(), [](void* self, const char* text, int size) {
            get(self).text({text, static_cast<std::size_t>(size)});
        });
        // It could define short names for long texts, so that a small body becomes a huge one.
        XML_SetStartDoctypeDeclHandler(
            parser_.get(), [](void* self, const char*, const char*, const char*, int) {
                get(self).refuse();
            });
    }

    std::optional<DeleteList> read(std::span<const std::byte> xml) {
        const auto status = XML_Parse(parser_.get(), reinterpret_cast<const char*>(xml.data()),
                                      static_cast<int>(xml.size()), XML_TRUE);
        if (status != XML_STATUS_OK || refused_ || list_.entries.empty()) return std::nullopt;
        return std::move(list_);
    }

private:
    enum class Place { document, list, entry, key, condition, quiet };

    static Reader& get(void* self) { return *static_cast<Reader*>(self); }

    // Expat may still make a few calls after this.
    void refuse() {
        refused_ = true;
        XML_StopParser(parser_.get(), XML_FALSE);
    }

    void start(std::string_view name) {
        if (refused_) return;
        text_.clear();
        if (place_ == Place::document && name == "Delete") {
            place_ = Place::list;
        } else if (place_ == Place::list && name == "Object" &&
                   list_.entries.size() < kMaxEntries) {
            place_ = Place::entry;
            list_.entries.emplace_back();
        } else if (place_ == Place::list && name == "Quiet") {
            place_ = Place::quiet;
        } else if (place_ == Place::entry && name == "Key" && list_.entries.back().key.empty()) {
            place_ = Place::key;
        } else if (place_ == Place::entry && (name == "VersionId" || name == "ETag" ||
                                              name == "LastModifiedTime" || name == "Size")) {
            place_ = Place::condition;
            list_.entries.back().has_condition = true;
        } else {
            refuse();
        }
    }

    // Expat checks itself that this is the end of what was started last.
    void end() {
        if (refused_) return;
        switch (place_) {
            case Place::key:
                if (text_.empty()) return refuse();
                list_.entries.back().key = std::move(text_);
                place_ = Place::entry;
                break;
            case Place::condition:
                place_ = Place::entry;
                break;
            case Place::quiet:
                if (text_ != "true" && text_ != "false") return refuse();
                list_.quiet = text_ == "true";
                place_ = Place::list;
                break;
            case Place::entry:
                if (list_.entries.back().key.empty()) return refuse();
                place_ = Place::list;
                break;
            case Place::list:
            case Place::document:
                place_ = Place::document;
                break;
        }
        text_.clear();
    }

    // One text can arrive in several pieces.
    void text(std::string_view piece) {
        if (refused_) return;
        if (place_ == Place::key || place_ == Place::condition || place_ == Place::quiet) {
            text_ += piece;
        } else if (piece.find_first_not_of(" \t\r\n") != piece.npos) {
            refuse();
        }
    }

    std::unique_ptr<XML_ParserStruct, decltype(&XML_ParserFree)> parser_;
    Place place_ = Place::document;
    std::string text_;  // of the innermost element, up to here
    DeleteList list_;
    bool refused_ = false;
};

// The key came out of XML, so it holds only characters that XML can hold.
std::string escape_key(std::string_view key) {
    std::string escaped;
    for (const char c : key) {
        switch (c) {
            case '&': escaped += "&amp;"; break;
            case '<': escaped += "&lt;"; break;
            case '>': escaped += "&gt;"; break;
            case '\r': escaped += "&#13;"; break;  // a plain one would be read as a line feed
            default: escaped += c;
        }
    }
    return escaped;
}

}  // namespace

std::expected<DeleteList, S3Error> parse_delete_list(std::span<const std::byte> xml) {
    auto list = Reader().read(xml);
    if (!list) return std::unexpected(errors::kMalformedXml);
    return std::move(*list);
}

std::string to_xml(const std::vector<DeleteOutcome>& outcomes, bool quiet) {
    std::string xml =
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
        "<DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">";
    for (const auto& [key, error] : outcomes) {
        if (error) {
            xml.append("<Error><Key>").append(escape_key(key)).append("</Key><Code>");
            xml.append(error->code).append("</Code><Message>").append(error->message);
            xml.append("</Message></Error>");
        } else if (!quiet) {
            xml.append("<Deleted><Key>").append(escape_key(key)).append("</Key></Deleted>");
        }
    }
    return xml.append("</DeleteResult>");
}

}  // namespace ostore::http
