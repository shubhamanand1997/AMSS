#include "storage/chunk_sealing/amss2_parameters.hpp"

namespace hyrise {

AMSS2Parameters& AMSS2Parameters::instance() {
    static AMSS2Parameters parameters;
    return parameters;
}

}
