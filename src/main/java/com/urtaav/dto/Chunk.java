package com.urtaav.dto;

import lombok.Data;
import java.util.ArrayList;
import java.util.List;


@Data
public class Chunk {
    private String jobId;
    private int chunkIndex;
    private int totalChunks;
    private List<SalarioDto> rows = new ArrayList<>();
}