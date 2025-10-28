package com.urtaav.service;

import com.urtaav.dto.Chunk;
import com.urtaav.dto.SalarioDto;
import org.apache.poi.ss.usermodel.*;
import org.springframework.stereotype.Service;

import java.io.File;
import java.io.FileInputStream;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

@Service
public class ExcelChunkerService {

    // Lee de forma relativamente eficiente. Para archivos muy grandes usar el Event API (SAX).
    public List<Chunk> chunkFile(File file, int rowsPerChunk) throws Exception {
        List<Chunk> result = new ArrayList<>();
        try (Workbook wb = WorkbookFactory.create(new FileInputStream(file))) {
            Sheet sheet = wb.getSheetAt(0);
            Iterator<Row> rows = sheet.iterator();

            // Validar headers si existen
            if (!rows.hasNext()) return result;
            Row header = rows.next();
            validateHeader(header);

            Chunk current = new Chunk();
            while (rows.hasNext()) {
                Row row = rows.next();
                // Saltar filas vacías
                if (isRowEmpty(row)) continue;

                SalarioDto dto = mapRowToDto(row);
                current.getRows().add(dto);

                if (current.getRows().size() >= rowsPerChunk) {
                    result.add(current);
                    current = new Chunk();
                }
            }
            if (!current.getRows().isEmpty()) result.add(current);
        }
        return result;
    }

    private void validateHeader(Row header) {
        // Opcional: validar nombres de columnas básicos, lanzar excepción si no coinciden
        // Ejemplo simple (descomentar si quieres validación estricta):
        // if (!"numeroEmpleado".equals(header.getCell(0).getStringCellValue())) throw new IllegalArgumentException("Header inválido");
    }

    private boolean isRowEmpty(Row row) {
        for (Cell c : row) {
            if (c != null && c.getCellType() != CellType.BLANK) return false;
        }
        return true;
    }

    private SalarioDto mapRowToDto(Row row) {
        SalarioDto dto = new SalarioDto();
        dto.setNumeroEmpleado(getStringCell(row, 0));
        dto.setNombreCompleto(getStringCell(row, 1));
        dto.setPuesto(getStringCell(row, 2));
        dto.setSalarioBase(getNumericCell(row, 3));
        dto.setBonos(getNumericCell(row, 4));
        dto.setDeducciones(getNumericCell(row, 5));
        dto.setFechaPago(LocalDate.now());
        return dto;
    }

    private String getStringCell(Row row, int idx) {
        try {
            Cell c = row.getCell(idx);
            if (c == null) return "";
            return c.toString().trim();
        } catch (Exception e) {
            return "";
        }
    }

    private BigDecimal getNumericCell(Row row, int idx) {
        try {
            Cell c = row.getCell(idx);
            if (c == null) return BigDecimal.ZERO;
            if (c.getCellType() == CellType.NUMERIC) {
                return BigDecimal.valueOf(c.getNumericCellValue());
            } else {
                String s = c.toString().replace(",", "").trim();
                if (s.isEmpty()) return BigDecimal.ZERO;
                return new BigDecimal(s);
            }
        } catch (Exception e) {
            return BigDecimal.ZERO;
        }
    }
}