// Runs raw frames through C++ morgul's DataStreamHandler: everything it does to an
// image, from checking the header to the message for the writer. Only slsReceiver is
// left out. Built by build.sh.
//
// harness GAIN_MAPS ZMQ_PORT EXP_LENGTH WAVELENGTH RUN...
// where RUN is raw:FILE, normal:FILE or pedestal:F:L:FILE

#include "live.cxx"

#include <fstream>
#include <sstream>

int main(int argc, char **argv) {
    if (argc < 6) return 2;
    const uint16_t zmq_port = std::stoi(argv[2]);
    const uint32_t exp_length = std::stoul(argv[3]);
    const std::string wavelength = argv[4];
    constexpr int MODULES = 36, COLUMNS = 3;

    auto gains = GainData(argv[1], JF9M);
    gains.upload();
    auto pedestals = PedestalsLibrary(JF9M);
    auto feedback = std::make_shared<BlockingConcurrentQueue<AcquisitionState>>(32);
    std::vector<std::shared_ptr<DataStreamHandler>> handlers;
    std::vector<std::jthread> threads;
    std::stop_source stop;
    for (int m = 0; m < MODULES; ++m) {
        handlers.push_back(std::make_shared<DataStreamHandler>(
            JF9M, 30000 + m, zmq_port + m, gains, pedestals, feedback));
        threads.emplace_back(&DataStreamHandler::listen, handlers[m].get(), stop.get_token());
    }

    for (int a = 5; a < argc; ++a) {
        std::vector<std::string> parts;
        std::stringstream spec(argv[a]);
        for (std::string s; std::getline(spec, s, ':');) parts.push_back(s);
        std::map<std::string, std::string> extra{{"wavelength", wavelength}};
        if (parts[0] == "raw") extra["raw"] = "true";
        if (parts[0] == "pedestal") {
            extra["pedestal"] = "true";
            extra["pedestal_frames"] = parts[1];
            extra["pedestal_loops"] = parts[2];
        }
        std::ifstream file(parts.back(), std::ios::binary);
        std::vector<uint16_t> image(HM_PIXELS);
        for (size_t i = 0; file.read(reinterpret_cast<char *>(image.data()), HM_PIXELS * 2); ++i) {
            for (int m = 0; m < MODULES; ++m) {
                SLSHeader h{};
                // Modules are numbered along each row, with two streams each
                h.column = m / 2 % COLUMNS;
                h.row = m / 2 / COLUMNS * 2 + m % 2;
                h.expLength = exp_length;
                h.frameIndex = i;
                h.detectorFrameNumber = 1000 + i;
                h.shape = {1024, 256};
                h.dls = DLSHeaderAdditions::from_map(extra);
                h.udp_port = 30000 + m;
                if (!handlers[m]->pass_frame_into_handler(h, image)) return 1;
            }
            std::this_thread::sleep_for(5ms);
        }
        // As do_live's main loop does, but without saving the pedestals
        for (int ended = 0; ended < MODULES;) {
            AcquisitionState state;
            feedback->wait_dequeue(state);
            ended += std::holds_alternative<acqstate::Ended>(state);
        }
        acquisition_number += 1;
    }
    std::this_thread::sleep_for(1s);
    stop.request_stop();
}
