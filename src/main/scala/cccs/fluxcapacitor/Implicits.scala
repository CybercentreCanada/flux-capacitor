package cccs.fluxcapacitor

import org.apache.spark.sql.Row

object Implicits {
  implicit class AsRow(row: Row) {
    def getFieldAs[T](col: String): T = {
      val parts = col.split('.')

      parts.init
        .foldLeft(row) {
          case (row, part) => {
            val next_row = row.getAs[Row](part)
            if (next_row == null) {
              return null.asInstanceOf[T]
            } else {
              next_row
            }
          }
        }
        .getAs[T](parts.last)
    }
  }
}
