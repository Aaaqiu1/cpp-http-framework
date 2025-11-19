cmake_minimum_required(VERSION 3.10)
project(httpCXX VERSION 1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_executable(outDebug main.cpp)

# 如果用了多线程（如 std::thread），取消下一行注释
target_link_libraries(outDebug PRIVATE pthread)