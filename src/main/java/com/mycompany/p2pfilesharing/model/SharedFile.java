package com.mycompany.p2pfilesharing.model;

/** Một kết quả tìm kiếm cùng peer thực sự cung cấp nội dung. */
public record SharedFile(FileManifest manifest, Peer peer) { }
